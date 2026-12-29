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

use crate::master::fs::context::ValidateAddBlock;
use crate::master::fs::follower_block_report::{
    DeferredBlockReport, FollowerBlockReportState, MAX_DEFERRED_FOLLOWER_REPORTS,
};
use crate::master::fs::full_block_report::{
    FullReportInventory, FullReportProgress, FullReportTracker,
};
use crate::master::fs::policy::{ChooseContext, NoAvailableWorker};
use crate::master::journal::JournalSystem;
use crate::master::meta::inode::{
    InodeFile, InodePath, InodePtr, InodeView, ViewAlias, PATH_SEPARATOR, ROOT_INODE_ID,
};
use crate::master::meta::{
    trash, CacheInvalidationResult, FsDir, InodeId, LockValidity, RestoredTrashEntry, TrashListing,
    TrashScanPage,
};
use crate::master::mount::MountTable;

use crate::master::fs::state::{monotonic_ms, ClientSession, SessionHeartbeat, SessionMap};
use crate::master::fs::worker_manager::{SettleEntry, WorkerManager};
use crate::master::fs::{DeleteResult, PurgeStop};
use crate::master::meta::store::OwnerKind;
use crate::master::replication::master_replication_handler::MasterReplicationHandler;
use crate::master::{Master, MasterMonitor, SyncFsDir, SyncSessionMap, SyncWorkerManager};
use curvine_config::{ClusterConf, MasterConf};
use curvine_core_error::{err_box, err_ext, try_option, CommonResult};
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_model::*;
use curvine_raft::raft::{FollowerReadRefusal, FollowerReadinessSnapshot, RoleState};
use curvine_runtime::common::LocalTime;
use curvine_runtime::runtime::GroupExecutor;
use curvine_runtime::sync::ArcRwLock;
use log::{error, info, warn};
use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
#[cfg(test)]
use std::sync::mpsc;
use std::sync::{Arc, Weak};
use std::time::Duration;
#[cfg(test)]
use std::time::Instant;

/// How a delete treats the recycle bin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteMode {
    /// Follow the recycle-bin configuration: soft delete when
    /// `master.trash_enabled` is set, permanent otherwise.
    Default,
    /// Always purge permanently. Used by mounted deletes, cache frees and every
    /// path that already lives under `/.Trash`.
    SkipTrash,
    /// Stage the entry under `/.Trash/.pending` and let the purger reclaim it in
    /// the background, regardless of `master.trash_enabled`. Falls back to a
    /// permanent delete for paths already inside the trash namespace.
    AsyncPurge,
    /// Permanent delete of a mounted path. The client already removed the UFS
    /// object, so the entry is never trashed or staged: a staging rename would
    /// be replayed as a UFS rename.
    Mounted,
}

pub struct CvMetadataSnapshotEntry {
    pub status: FileStatus,
    pub blocks: Option<FileBlocks>,
}

pub struct CvMetadataSnapshotPage {
    pub entries: Vec<CvMetadataSnapshotEntry>,
    pub next_page_token: Option<String>,
    pub epoch: u64,
}

/// One client session as reported by the master status surface (#1885).
#[derive(Debug, Clone, Default, Serialize)]
pub struct SessionSummary {
    pub client_id: String,
    pub hostname: String,
    pub ip_addr: String,
    pub pid: Option<u32>,
    pub mount_point: Option<String>,
    pub client_version: Option<String>,
    pub heartbeat_interval_ms: u64,
    /// Unix epoch milliseconds, converted from the session map's process-local
    /// `monotonic_ms` clock at snapshot time. Accurate to the wall clock at the
    /// moment of the request; not stable across master restarts.
    pub started_at: u64,
    /// Unix epoch milliseconds, same conversion as `started_at`.
    pub last_heartbeat: u64,
    /// Unix epoch milliseconds, same conversion as `started_at`.
    pub expire_at: u64,
    /// Whether the lease is still valid at the time of the snapshot (judged on
    /// the monotonic clock, so it does not depend on the conversion above).
    pub live: bool,
    /// Locks this client owns that are indexed for reclamation.
    pub lock_hints: usize,
    /// Writer markers this client owns.
    pub writer_hints: usize,
}

/// Returns committed block IDs that carry durable data (`block_len > 0` and at
/// least one reported location) but fewer locations than `replicas`.
fn under_replicated_commit_ids(commit_blocks: &[CommitBlock], replicas: u8) -> Vec<i64> {
    let target = usize::from(replicas);
    if target <= 1 {
        return Vec::new();
    }
    commit_blocks
        .iter()
        .filter(|c| c.block_len > 0 && !c.locations.is_empty() && c.locations.len() < target)
        .map(|c| c.block_id)
        .collect()
}

fn report_under_replicated_commits(
    replication_handler: Option<&MasterReplicationHandler>,
    block_ids: Vec<i64>,
) {
    if block_ids.is_empty() {
        return;
    }
    let Some(handler) = replication_handler else {
        return;
    };
    let count = block_ids.len();
    if let Err(e) = handler.report_under_replicated_blocks(0, block_ids) {
        error!(
            "Errors on reporting {} under-replicated committed blocks: {:?}",
            count, e
        );
    }
}

#[derive(Default)]
pub struct CompleteFileOptions {
    pub only_flush: bool,
    pub return_file_blocks: bool,
    pub set_attr_opts: Option<SetAttrOpts>,
    /// Pre-allocated block the client never wrote; see `alloc_first_block`.
    pub release_block_id: Option<i64>,
}

#[derive(Clone)]
pub struct MasterFilesystem {
    pub fs_dir: SyncFsDir,
    /// Mount and bind-view records. Shared with `MountManager`; read paths
    /// canonicalize through it before taking `fs_dir` (lock order).
    pub mount_table: Arc<MountTable>,
    pub worker_manager: SyncWorkerManager,
    pub master_monitor: MasterMonitor,
    /// Leader-local client session leases (not journaled).
    pub session_map: SyncSessionMap,
    pub conf: Arc<MasterConf>,
    full_report_tracker: FullReportTracker,
    follower_full_report_tracker: FullReportTracker,
    follower_block_report_state: FollowerBlockReportState,
    follower_block_report_lock: Arc<RwLock<()>>,
    follower_read_contact_timeout_ms: u64,
    full_block_reconciles: Arc<Mutex<HashMap<u32, FullBlockReconcileState>>>,
    /// Test-only: parks a reconcile between its generation check and its prune/apply.
    #[cfg(test)]
    reconcile_prune_gate: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
    /// Test-only: parks a block report between its inode check and its apply.
    #[cfg(test)]
    block_report_apply_gate: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
    /// Test-only: parks a lost-worker cleanup after its location delete.
    #[cfg(test)]
    lost_worker_cleanup_gate: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
    full_block_reconcile_executor: Arc<GroupExecutor>,
    /// Serialises drains of `/.Trash/.pending`. The blocking empty-trash call
    /// owns the staging directory across staging and draining, and the
    /// background purger skips a cycle while that lock is held, so the two can
    /// never reclaim the same entry and the blocking caller always reports the
    /// totals it actually reclaimed.
    pending_drain: Arc<Mutex<()>>,
    /// Leader-local registry of blocks handed out by `alloc_first_block` that
    /// only their creator may still release (not journaled). An entry is
    /// dropped as soon as the block is committed or handed to any other
    /// caller (OpenFile for write, AddBlock reuse, AssignWorker), so a stale
    /// release can never remove a block another writer is using. Lock order:
    /// always taken after `fs_dir`, never held while taking another lock.
    pre_alloc: Arc<Mutex<HashMap<i64, PreAllocBlock>>>,
    /// Block IDs committed with fewer replicas than `file.replicas` while the
    /// file is still writable (AddBlock, `only_flush`, or non-final multi-writer
    /// closes). Drained and reported only once `file.is_complete()` becomes true
    /// so writable blocks are never replicated mid-write.
    deferred_under_replicated: Arc<Mutex<HashMap<i64, Vec<i64>>>>,
    new_cache_files: Arc<Mutex<NewCacheFiles>>,
    /// `/.Trash/.purging` entries a synchronous delete is still purging. Entries
    /// are registered under the namespace write lock that stages them, so the
    /// background purger, which scans under the read lock, never adopts an entry
    /// whose caller is still reclaiming it.
    purging_inflight: Arc<Mutex<HashSet<String>>>,
}

/// Unregisters an in-flight `.purging` entry, also on early return or panic.
struct PurgingGuard<'a> {
    set: &'a Mutex<HashSet<String>>,
    path: &'a str,
}

impl Drop for PurgingGuard<'_> {
    fn drop(&mut self) {
        self.set.lock().remove(self.path);
    }
}

/// Reservation taken for a pre-allocated first block. The release settles the
/// block's bound credit on these workers, so only the stamps' worker ids are
/// consumed.
struct PreAllocBlock {
    /// `(worker_id, scheduled_since_ms)` right after the reservation.
    stamps: Vec<(u32, u64)>,
    alloc_ms: u64,
}

/// Above this many unreleased pre-allocations, entries older than the
/// reservation timeout are pruned. Pruning only turns a later release into a
/// no-op, which leaves the same empty block an unwritten AddBlock leaves.
const PRE_ALLOC_PRUNE_THRESHOLD: usize = 65536;

/// Upper bound on the depth of the live ancestor chain rebuilt for one export
/// file handle. Deep enough for any real dataset and small enough that a
/// corrupted parent link cannot spin.
pub const MAX_EXPORT_CHAIN_DEPTH: usize = 1024;

#[derive(Default)]
pub struct BlockReportResult {
    pub delete_blocks: Vec<i64>,
    /// Blocks reported as removed for failing checksum verification and
    /// queued for re-replication.
    pub corrupt_blocks: Vec<i64>,
    /// Test-only observation: newly quarantined blocks processed by this report.
    #[cfg(test)]
    pub quarantined_blocks: Vec<i64>,
    /// This master never saw the batches before this one, so the worker must
    /// resend the whole full report round.
    pub restart_full_report: bool,
}

#[derive(Default)]
pub struct LostWorkerLocationCleanup {
    pub removed_block_ids: Vec<i64>,
    pub replication_block_ids: Vec<i64>,
    /// UFS-backed cache files invalidated to UFS-only because their last
    /// readable cache block location went away with the worker.
    pub invalidated_files: usize,
}

pub(crate) enum BlockInodeState {
    File,
    Missing,
    NotFile,
}

fn child_snapshot_path(parent: &str, child_name: &str) -> String {
    if parent == "/" {
        format!("/{child_name}")
    } else {
        format!("{parent}/{child_name}")
    }
}

fn snapshot_token_in_subtree(token: &str, subtree_path: &str) -> bool {
    token == subtree_path
        || (subtree_path != "/"
            && token
                .strip_prefix(subtree_path)
                .map(|rest| rest.starts_with(PATH_SEPARATOR))
                .unwrap_or(false))
}

// Independent best-effort eligibility policy, not worker liveness policy.
const CACHE_FILE_TRACKER_LIMIT: usize = 65_536;
const CACHE_FILE_ELIGIBILITY_TTL_MS: u64 = 10 * 60 * 1000;
// Amortize cleanup under fs_dir: never scan the whole tracker on create.
const CACHE_FILE_PRUNE_BUDGET: usize = 16;

struct NewCacheFile {
    created_at: u64,
    closed: bool,
    published: bool,
    // Workers hold only Weak references. Removal/expiry revokes all blocks,
    // including frozen batches, without taking worker_manager or scanning.
    lease: Arc<()>,
}

/// Deferred publication must not keep eligibility alive after a mutation.
struct CacheCompletion {
    inode_id: i64,
    lease: Weak<()>,
    epoch: (u64, u64),
}

#[derive(Default)]
struct NewCacheFiles {
    files: HashMap<i64, NewCacheFile>,
    prune_queue: VecDeque<i64>,
    term: Option<(u64, u64)>,
}

impl NewCacheFiles {
    fn insert(&mut self, id: i64) -> ReadCacheReservationEvents {
        self.insert_at(id, monotonic_ms())
    }

    fn insert_at(&mut self, id: i64, now: u64) -> ReadCacheReservationEvents {
        let mut events = ReadCacheReservationEvents::default();
        for _ in 0..self.prune_queue.len().min(CACHE_FILE_PRUNE_BUDGET) {
            let candidate = self.prune_queue.pop_front().unwrap();
            let Some(entry) = self.files.get(&candidate) else {
                continue;
            };
            let expired = now.saturating_sub(entry.created_at) >= CACHE_FILE_ELIGIBILITY_TTL_MS;
            let completed = entry.published && Arc::weak_count(&entry.lease) == 0;
            if expired || completed {
                if expired && !completed {
                    events.skip(ReadCacheSkipReason::TrackerTtl);
                }
                self.files.remove(&candidate);
            } else {
                self.prune_queue.push_back(candidate);
            }
        }
        if self.files.len() < CACHE_FILE_TRACKER_LIMIT {
            self.prune_queue.push_back(id);
            self.files.insert(
                id,
                NewCacheFile {
                    created_at: now,
                    closed: false,
                    published: false,
                    lease: Arc::new(()),
                },
            );
        } else {
            events.skip(ReadCacheSkipReason::TrackerLimit);
        }
        events
    }
}

struct FullBlockReconcileState {
    running: bool,
    generation: u64,
    pending: Option<FullBlockReconcileJob>,
}

struct FullBlockReconcileJob {
    generation: u64,
    reported_blocks: HashSet<i64>,
}

struct FollowerFullBlockReconcileJob {
    worker_id: u32,
    generation: u64,
    term: u64,
    leadership_epoch: u64,
    worker_session_id: String,
    report_id: u64,
    inventory: FullReportInventory,
    /// Position of the completing batch, so an aborted round accepts its resend
    /// instead of treating it as a lost prefix.
    resume_batch_index: Option<u64>,
}

const FULL_BLOCK_RECONCILE_THREADS: usize = 2;
const FULL_BLOCK_RECONCILE_QUEUE_SIZE: usize = 128;
const FOLLOWER_FULL_REPORT_INVENTORY_LIMIT: usize = FULL_BLOCK_RECONCILE_THREADS;

impl MasterFilesystem {
    // Max block-report location updates applied under a single fs_dir write lock.
    const BLOCK_REPORT_WRITE_CHUNK: usize = 4096;
    // Max lost-worker block ids inspected under a single fs_dir write lock.
    const LOST_WORKER_INVALIDATION_CHUNK: usize = Self::BLOCK_REPORT_WRITE_CHUNK;

    fn validate_alloc_capacity(
        current_len: i64,
        replicas: u8,
        opts: &FileAllocOpts,
        available: i64,
    ) -> FsResult<()> {
        if opts.truncate || opts.len <= current_len {
            return Ok(());
        }

        let logical_growth = opts.len - current_len;
        let required = logical_growth.saturating_mul(i64::from(replicas));
        if required > available {
            return err_ext!(FsError::disk_out_of_space(format!(
                "fallocate requires {} bytes for {} replicas, but only {} bytes are available",
                logical_growth, replicas, available
            )));
        }

        Ok(())
    }

    pub fn new(
        conf: &ClusterConf,
        fs_dir: SyncFsDir,
        worker_manager: SyncWorkerManager,
        master_monitor: MasterMonitor,
    ) -> Self {
        let follower_read_contact_timeout_ms = conf
            .journal
            .follower_read_contact_timeout_ms()
            .unwrap_or_default();
        let mount_table = Arc::new(MountTable::new(fs_dir.clone()));
        Self {
            fs_dir,
            mount_table,
            worker_manager,
            master_monitor,
            session_map: ArcRwLock::new(SessionMap::new(conf.master.client_session_timeout_ms())),
            conf: Arc::new(conf.master.clone()),
            full_report_tracker: Default::default(),
            follower_full_report_tracker: FullReportTracker::with_inventory_limit(
                FOLLOWER_FULL_REPORT_INVENTORY_LIMIT,
            ),
            follower_block_report_state: Default::default(),
            follower_block_report_lock: Default::default(),
            follower_read_contact_timeout_ms,
            full_block_reconciles: Default::default(),
            #[cfg(test)]
            reconcile_prune_gate: Default::default(),
            #[cfg(test)]
            block_report_apply_gate: Default::default(),
            #[cfg(test)]
            lost_worker_cleanup_gate: Default::default(),
            full_block_reconcile_executor: Arc::new(GroupExecutor::new(
                "master-full-block-reconcile",
                FULL_BLOCK_RECONCILE_THREADS,
                FULL_BLOCK_RECONCILE_QUEUE_SIZE,
            )),
            pending_drain: Default::default(),
            pre_alloc: Default::default(),
            deferred_under_replicated: Default::default(),
            new_cache_files: Default::default(),
            purging_inflight: Default::default(),
        }
    }

    pub fn with_js(conf: &ClusterConf, js: &JournalSystem) -> Self {
        let follower_read_contact_timeout_ms = conf
            .journal
            .follower_read_contact_timeout_ms()
            .unwrap_or_default();
        Self {
            fs_dir: js.fs().fs_dir.clone(),
            mount_table: js.fs().mount_table.clone(),
            worker_manager: js.worker_manager(),
            master_monitor: js.master_monitor(),
            // Share the journal system's registry: every handle on the same
            // master must see one set of client sessions.
            session_map: js.fs().session_map.clone(),
            conf: Arc::new(conf.master.clone()),
            full_report_tracker: Default::default(),
            follower_full_report_tracker: FullReportTracker::with_inventory_limit(
                FOLLOWER_FULL_REPORT_INVENTORY_LIMIT,
            ),
            follower_block_report_state: Default::default(),
            follower_block_report_lock: Default::default(),
            follower_read_contact_timeout_ms,
            full_block_reconciles: Default::default(),
            #[cfg(test)]
            reconcile_prune_gate: Default::default(),
            #[cfg(test)]
            block_report_apply_gate: Default::default(),
            #[cfg(test)]
            lost_worker_cleanup_gate: Default::default(),
            full_block_reconcile_executor: Arc::new(GroupExecutor::new(
                "master-full-block-reconcile",
                FULL_BLOCK_RECONCILE_THREADS,
                FULL_BLOCK_RECONCILE_QUEUE_SIZE,
            )),
            pending_drain: Default::default(),
            // Shared like `session_map`: CreateFile and CompleteFile may be
            // served by different handles on the same master.
            pre_alloc: js.fs().pre_alloc.clone(),
            deferred_under_replicated: js.fs().deferred_under_replicated.clone(),
            new_cache_files: js.fs().new_cache_files.clone(),
            // Shared like `session_map`: every handle must agree on which
            // `.purging` entries a synchronous delete still owns.
            purging_inflight: js.fs().purging_inflight.clone(),
        }
    }

    /// Adopt the client-session lease epoch for the raft term this master is
    /// serving (#1883 review).
    ///
    /// `SessionMap::created_at` is seeded when the process starts, but the grace
    /// window it feeds (`#1879` lock validity, `#1884` reaper) must be measured
    /// from election: a standby promoted hours later would otherwise find the
    /// window already expired and could release a healthy client's locks. The term
    /// is published by the journal loader, so no standby hook is needed - a
    /// promotion always observes a higher term than the leadership it replaces.
    ///
    /// Every leader-side consumer of `created_at` must call this before reading
    /// it. Callers that also write a session should use [`MasterFilesystem::heartbeat_in_epoch`]
    /// so adoption and the write share one lock.
    pub fn adopt_session_epoch(&self, now: u64) {
        self.session_map
            .write()
            .adopt(self.master_monitor.term(), now);
    }

    /// Adopt the current term and register or renew `hb` under one lock.
    ///
    /// Returns `(new_session, session_timeout_ms)`, so a caller needs exactly one
    /// session-map guard for both the epoch and the write.
    pub(crate) fn heartbeat_in_epoch(&self, hb: SessionHeartbeat, now: u64) -> (bool, u64) {
        let term = self.master_monitor.term();
        let mut sessions = self.session_map.write();
        let new_session = sessions.heartbeat_in_epoch(hb, term, now);
        // Publish the gauge on every renewal too (#1885): the count is what the
        // status graph shows, and a renewal that follows a lapsed lease must move
        // it once the session is re-registered.
        //
        // Read `len` and set the gauge inside the write guard (#1885 review), so
        // publication order is the registration order and a stale count can never
        // overwrite a newer one.
        let active = sessions.len() as i64;
        let session_timeout_ms = sessions.session_timeout_ms();
        if let Ok(metrics) = Master::get_metrics() {
            metrics.active_sessions.set(active);
        }
        (new_session, session_timeout_ms)
    }

    pub fn check_parent(path: &InodePath) -> FsResult<()> {
        // The root directory must exist.All /a does not require verification
        if path.len() > 2 {
            if let Some(v) = path.get_inode(-2) {
                if !v.is_dir() {
                    err_box!(
                        "Parent path is not a directory:: {}",
                        path.get_parent_path()
                    )
                } else {
                    Ok(())
                }
            } else {
                err_ext!(FsError::file_not_found(path.get_parent_path()))
            }
        } else {
            Ok(())
        }
    }

    pub fn print_tree(&self) {
        let fs_dir = self.fs_dir.read();
        fs_dir.print_tree();
    }

    pub fn mkdir_with_opts<T: AsRef<str>>(&self, path: T, opts: MkdirOpts) -> FsResult<FileStatus> {
        self.check_mount_write(path.as_ref())?;
        let mut fs_dir = self.fs_dir.write();
        // Re-check under the namespace lock: an update can install a read-only view between the early gate and here.
        self.check_mount_write(path.as_ref())?;
        self.master_monitor.check_serving()?;
        let inp = self.resolve_path(&fs_dir, path.as_ref())?;
        Self::check_not_reserved_path(inp.path())?;

        // Creation of root directory is not allowed
        if inp.is_root() {
            return err_box!("Not allowed to create existing root path: {}", inp.path());
        }

        if inp.is_full() {
            if opts.create_parent {
                if let Some(last_inode) = inp.get_last_inode() {
                    if last_inode.is_dir() {
                        let status = last_inode.to_file_status(inp.path())?;
                        return Ok(status);
                    }
                }
            }
            return err_ext!(FsError::file_exists(inp.path()));
        }

        self.check_path_length(inp.canonical_path())?;

        // Check whether the directory can be created recursively.
        if !opts.create_parent {
            Self::check_parent(&inp)?;
        }

        let inp = fs_dir.mkdir(inp, opts)?;
        let last = try_option!(
            inp.get_last_inode(),
            "Path {} has no inode after mkdir",
            inp.path()
        );
        let status = last.to_file_status(inp.path())?;
        Ok(status)
    }

    pub fn mkdir<T: AsRef<str>>(&self, path: T, create_parent: bool) -> FsResult<FileStatus> {
        let opts = MkdirOpts::with_create(create_parent);
        self.mkdir_with_opts(path, opts)
    }

    // Permanently delete a path, bypassing the recycle bin.
    // Internal callers (TTL eviction, quota) count the inode's bytes as
    // reclaimed, so this must never route through the recycle bin.
    pub fn delete<T: AsRef<str>>(&self, path: T, recursive: bool) -> FsResult<DeleteResult> {
        self.delete_with_mode(path, recursive, DeleteMode::SkipTrash)
    }

    pub fn delete_with_mode<T: AsRef<str>>(
        &self,
        path: T,
        recursive: bool,
        mode: DeleteMode,
    ) -> FsResult<DeleteResult> {
        self.check_mount_write(path.as_ref())?;
        let (mut delete_res, staged) = {
            let mut fs_dir = self.fs_dir.write();
            self.delete_locked(&mut fs_dir, path.as_ref(), recursive, mode)?
        };
        self.release_deleted_blocks(&mut delete_res);
        if let Some(staged) = staged {
            self.finish_staged_delete(&staged, &mut delete_res);
        }

        Ok(delete_res)
    }

    /// Leader-fenced variant of `delete_with_mode`. Serving readiness is
    /// re-checked while holding the same write lock that guards the metadata
    /// mutation, so a demotion or a replay-pending term cannot interleave
    /// between the check and the delete. Returns `None` when this node is no
    /// longer serving writes.
    pub fn delete_with_mode_if_active<T: AsRef<str>>(
        &self,
        path: T,
        recursive: bool,
        mode: DeleteMode,
    ) -> FsResult<Option<DeleteResult>> {
        let (mut delete_res, staged) = {
            let mut fs_dir = self.fs_dir.write();
            if !self.master_monitor.is_serving() {
                return Ok(None);
            }
            self.delete_locked(&mut fs_dir, path.as_ref(), recursive, mode)?
        };
        self.release_deleted_blocks(&mut delete_res);
        if let Some(staged) = staged {
            self.finish_staged_delete(&staged, &mut delete_res);
        }

        Ok(Some(delete_res))
    }

    /// Returns the delete result and, when the subtree was staged for a bounded
    /// purge, the `/.Trash/.purging` path the caller must purge after releasing
    /// the namespace lock.
    fn delete_locked(
        &self,
        fs_dir: &mut FsDir,
        path: &str,
        recursive: bool,
        mode: DeleteMode,
    ) -> FsResult<(DeleteResult, Option<String>)> {
        self.check_mount_write(path)?;
        self.reject_bind_root_mutation(path)?;
        let inp = self.resolve_path(fs_dir, path)?;
        self.reject_bind_source_mutation(inp.canonical_path())?;

        // Removing the root would orphan every trashed entry. Entries below it
        // stay permanently deletable so the recycle bin can be emptied.
        if inp.path() == trash::TRASH_ROOT {
            return err_ext!(FsError::invalid_argument(
                "the recycle bin root cannot be deleted"
            ));
        }

        // A mount root is removed by unmounting, never by a filesystem delete:
        // dropping the inode would leave a mount table entry that can no longer
        // be resolved. Mount roots are always directories, so the per-file
        // delete path never pays for this mount-table lookup.
        if matches!(inp.get_last_inode(), Some(inode) if inode.is_dir())
            && fs_dir.is_mount_root(inp.path())?
        {
            return err_ext!(FsError::invalid_argument(format!(
                "cannot delete mount point root: {}",
                inp.path()
            )));
        }

        // Entries already inside /.Trash are always purged permanently, so the
        // bin cannot be used to hide data from a purge.
        let in_trash = trash::is_trash_path(inp.path());
        let soft_delete = match mode {
            DeleteMode::SkipTrash | DeleteMode::Mounted => false,
            DeleteMode::AsyncPurge => !in_trash,
            DeleteMode::Default => self.conf.trash_enabled && !in_trash,
        };

        if !soft_delete && recursive && self.should_stage_delete(&inp, mode) {
            let staged = fs_dir.stage_for_purge(&inp)?;
            // Registered before the write lock is released; see
            // `purging_inflight`.
            self.purging_inflight.lock().insert(staged.clone());
            return Ok((DeleteResult::new(), Some(staged)));
        }

        // The callee reports how the delete was actually served: a shared inode
        // or an unresolved entry falls back to a permanent unlink even when the
        // trash is enabled, and must not claim to be recoverable or staged.
        let delete_res = match mode {
            DeleteMode::AsyncPurge if soft_delete => fs_dir.trash_pending(&inp, recursive)?,
            _ if soft_delete => fs_dir.trash(&inp, recursive)?,
            _ => fs_dir.delete(&inp, recursive)?,
        };
        Ok((delete_res, None))
    }

    /// A permanent recursive delete is staged when the target is a directory
    /// with at least `delete_stage_min_children` direct children (#1864).
    /// Mounted paths and anything already inside a staging area are deleted
    /// directly.
    fn should_stage_delete(&self, inp: &InodePath, mode: DeleteMode) -> bool {
        let min_children = self.conf.delete_stage_min_children;
        if min_children == 0
            || matches!(mode, DeleteMode::Mounted)
            || inp.is_root()
            || trash::is_staging_path(inp.path())
        {
            return false;
        }
        match inp.get_last_inode() {
            Some(inode) => inode.is_dir() && inode.child_len() >= min_children,
            None => false,
        }
    }

    /// Purges a staged delete in bounded batches, releasing the namespace lock
    /// between batches, and folds the reclaimed counts into `delete_res`.
    ///
    /// The namespace change is already committed and journaled, so the delete
    /// itself has succeeded. If the purge stops early (stopped serving writes or
    /// a failed batch) the entry stays in `/.Trash/.purging`, the result reports
    /// `purge_pending` with the counts reclaimed so far, and the background
    /// purger finishes it.
    fn finish_staged_delete(&self, staged: &str, delete_res: &mut DeleteResult) {
        let _guard = PurgingGuard {
            set: &self.purging_inflight,
            path: staged,
        };
        let purger = crate::master::fs::TrashPurger::new(self.clone(), self.master_monitor.clone());
        // Batches applied before an early stop are already reclaimed, so they
        // are reported even when the rest is left for the purger.
        let (outcome, stop) = purger.purge_entry_partial(staged);
        delete_res.inodes += outcome.inodes;
        delete_res.bytes += outcome.bytes;
        match stop {
            None => {}
            Some(PurgeStop::NotServing) => {
                info!(
                    "stopped serving writes while purging {}; left for the purger",
                    staged
                );
                delete_res.purge_pending = true;
            }
            Some(PurgeStop::Failed(e)) => {
                warn!(
                    "purge of staged delete {} failed, left for the purger: {}",
                    staged, e
                );
                delete_res.purge_pending = true;
            }
        }
    }

    /// True while a synchronous delete is still purging the `.purging` entry.
    pub(crate) fn is_purge_inflight(&self, path: &str) -> bool {
        self.purging_inflight.lock().contains(path)
    }

    pub(crate) fn release_deleted_blocks(&self, delete_res: &mut DeleteResult) {
        let blocks = std::mem::take(&mut delete_res.blocks);
        // The namespace deletion is final. Drop stale creator release rights,
        // but retain reservation credit until each worker confirms deletion.
        self.forget_pre_alloc(blocks.keys().copied());
        self.remove_worker_blocks(&DeleteResult {
            inodes: 0,
            bytes: 0,
            blocks,
            trashed: false,
            purge_pending: false,
        });
    }

    /// Applies and journals one bounded trash purge batch.
    ///
    /// The batch is applied before it is journaled, like every other `FsDir`
    /// mutation: `JournalWriter::send` may emit a leader snapshot right after
    /// enqueueing the record, and that checkpoint must already reflect the
    /// purge, otherwise recovery from it would skip the batch and resurrect
    /// inodes whose blocks were already released. `purge_paths` commits the
    /// whole batch atomically, so a failed apply journals nothing. Returns
    /// `None` when this node is no longer serving writes.
    pub(crate) fn purge_trash_batch(
        &self,
        entry: &str,
        paths: &[String],
    ) -> FsResult<Option<(u64, u64)>> {
        let mut delete_res = {
            let mut fs_dir = self.fs_dir.write();
            if !self.master_monitor.is_serving() {
                return Ok(None);
            }

            let mtime = LocalTime::mills() as i64;
            let delete_res = fs_dir.purge_paths(paths, mtime)?;

            let writer = fs_dir.journal_writer.clone();
            writer.log_trash_purge(&fs_dir, entry, mtime, paths.to_vec())?;
            delete_res
        };

        self.release_deleted_blocks(&mut delete_res);
        Ok(Some((delete_res.inodes, delete_res.bytes)))
    }

    pub fn list_trash_page(
        &self,
        after: Option<&trash::TrashCursor>,
        limit: usize,
    ) -> FsResult<TrashListing> {
        let fs_dir = self.fs_dir.read();
        fs_dir.list_trash(after, limit)
    }

    pub fn list_trash(&self) -> FsResult<Vec<TrashEntry>> {
        const PAGE_SIZE: usize = 1000;
        let mut entries = Vec::new();
        let mut cursor = None;
        loop {
            let page = self.list_trash_page(cursor.as_ref(), PAGE_SIZE)?;
            entries.extend(page.entries);
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(entries),
            }
        }
    }

    pub fn restore_dst<T: AsRef<str>>(&self, path: T, dst: Option<&str>) -> FsResult<String> {
        let fs_dir = self.fs_dir.read();
        fs_dir.restore_dst(path.as_ref(), dst)
    }

    /// Returns one bounded page of expired trash entry paths. The namespace
    /// read lock is held only while scanning that page.
    pub fn scan_expired_trash(
        &self,
        cutoff_ms: i64,
        limit: usize,
        start_after: Option<&str>,
    ) -> FsResult<TrashScanPage> {
        let fs_dir = self.fs_dir.read();
        fs_dir.scan_expired_trash(cutoff_ms, limit, start_after)
    }

    /// Leader-fenced [`FsDir::claim_trash_entry_for_purge`]. Returns
    /// `Ok(None)` when this node is no longer serving writes and `Ok(Some(None))`
    /// when the entry already vanished. Serving readiness, not just the role, is
    /// required: claiming creates `/.Trash/.pending` and allocates an inode id.
    pub fn claim_trash_entry_for_purge(
        &self,
        trash_path: &str,
    ) -> FsResult<Option<Option<String>>> {
        let mut fs_dir = self.fs_dir.write();
        if !self.master_monitor.is_serving() {
            return Ok(None);
        }
        fs_dir.claim_trash_entry_for_purge(trash_path).map(Some)
    }

    /// One bounded page of `/.Trash/.pending` entries, i.e. entries staged by
    /// `async_delete` that are due for immediate reclamation.
    pub fn scan_pending_trash(
        &self,
        limit: usize,
        start_after: Option<&str>,
    ) -> FsResult<TrashScanPage> {
        let fs_dir = self.fs_dir.read();
        fs_dir.scan_pending_trash(limit, start_after)
    }

    /// One bounded page of `/.Trash/.purging` entries, including the ones a
    /// synchronous delete is still purging (see `is_purge_inflight`).
    pub fn scan_purging_trash(
        &self,
        limit: usize,
        start_after: Option<&str>,
    ) -> FsResult<TrashScanPage> {
        let fs_dir = self.fs_dir.read();
        fs_dir.scan_purging_trash(limit, start_after)
    }

    pub fn restore_trash<T: AsRef<str>>(
        &self,
        path: T,
        dst: Option<&str>,
        overwrite: bool,
    ) -> FsResult<RestoredTrashEntry> {
        let mut fs_dir = self.fs_dir.write();
        // Resolve the effective destination (explicit `dst` or the trashed
        // entry's origin) before moving anything. An overwrite restore into a
        // subdirectory view's source root would replace the inode the view
        // shares while its UFS path still names the old objects.
        let effective_dst = fs_dir.restore_dst(path.as_ref(), dst)?;
        self.check_path_length(&effective_dst)?;
        let (canonical_dst, _) = self.canonical_for(&effective_dst)?;
        self.reject_bind_source_mutation(&canonical_dst)?;
        let restored = fs_dir.restore_trash(path.as_ref(), dst, overwrite)?;
        drop(fs_dir);

        // Overwriting an existing destination deletes it; release its blocks
        // just like a regular rename-with-replace.
        if let Some(replaced) = &restored.replaced {
            self.remove_worker_blocks(replaced);
        }

        Ok(restored)
    }

    /// Stages every visible recycle-bin entry for the background purger and
    /// returns how many were accepted. Entries are renamed, not walked, so the
    /// call does not depend on the size of the trashed subtrees.
    ///
    /// Serving readiness is re-checked under each batch's write lock: a demotion
    /// or a replay-pending term while the loop is between batches must stop the
    /// staging instead of letting a leader with an incomplete view persist
    /// further renames and journal records.
    pub fn stage_trash_for_purge(&self) -> FsResult<u64> {
        const BATCH_SIZE: usize = 1000;

        // Snapshot the entries once: entries added after the snapshot stay for
        // the next empty, and each batch releases the write lock between renames.
        let entries = self.fs_dir.read().trash_entry_rel_paths()?;
        let mut staged = 0;
        for batch in entries.chunks(BATCH_SIZE) {
            let mut fs_dir = self.fs_dir.write();
            if !self.master_monitor.is_serving() {
                return err_ext!(FsError::not_leader(
                    "empty-trash staging lost serving readiness mid-sweep"
                ));
            }
            staged += fs_dir.stage_trash_entries(batch)?;
        }
        Ok(staged)
    }

    /// Takes ownership of `/.Trash/.pending` for a blocking drain.
    pub(crate) fn lock_pending_drain(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.pending_drain.lock()
    }

    /// Removes checkpoint directories that no longer hold any entry. Runs after
    /// staging or expunging has moved entries out, so the bin does not keep one
    /// empty directory per delete window it has ever used.
    /// Drops the checkpoint directories the expunger and EmptyTrash left empty.
    /// The walk runs in bounded batches so a bin holding thousands of drained
    /// checkpoints cannot stall foreground metadata operations under one lock
    /// hold; each batch examines at most `PRUNE_BATCH` sources.
    pub fn prune_empty_trash_checkpoints(&self) -> FsResult<u64> {
        const PRUNE_BATCH: usize = 64;
        let mut total = 0;
        let mut cursor = None;
        loop {
            let mut fs_dir = self.fs_dir.write();
            if !self.master_monitor.is_serving() {
                return Ok(total);
            }
            let (removed, next) =
                fs_dir.prune_empty_trash_checkpoints(PRUNE_BATCH, cursor.as_deref())?;
            total += removed;
            match next {
                Some(next) => cursor = Some(next),
                None => return Ok(total),
            }
            drop(fs_dir);
        }
    }

    /// Non-blocking variant used by the background purger, which must never
    /// queue behind a blocking empty-trash sweep.
    pub(crate) fn try_lock_pending_drain(&self) -> Option<parking_lot::MutexGuard<'_, ()>> {
        self.pending_drain.try_lock()
    }

    /// Drains `/.Trash/.pending` through the bounded purger until it is empty.
    /// Returns the real reclaimed counts; `blocks` are already handed to the
    /// worker managers by the purge batches themselves.
    pub fn drain_pending_trash(&self) -> FsResult<Option<DeleteResult>> {
        let _guard = self.lock_pending_drain();
        self.drain_pending_trash_owned()
    }

    /// Drain body that assumes the caller already owns the pending directory.
    fn drain_pending_trash_owned(&self) -> FsResult<Option<DeleteResult>> {
        const BATCH_SIZE: usize = 64;
        let purger = crate::master::fs::TrashPurger::new(self.clone(), self.master_monitor.clone());
        let mut total = DeleteResult::new();
        let mut start_after = None;

        loop {
            let page = self.scan_pending_trash(BATCH_SIZE, start_after.as_deref())?;
            for path in page.paths {
                let Some(outcome) = purger.purge_entry(&path)? else {
                    return Ok(None);
                };
                total.inodes += outcome.inodes;
                total.bytes += outcome.bytes;
            }
            match page.next_after {
                Some(next) => start_after = Some(next),
                None => return Ok(Some(total)),
            }
        }
    }

    /// Empties the recycle bin. Returns the number of accepted entries and, in
    /// wait mode, the counts actually reclaimed by the bounded purger.
    ///
    /// Both modes stage the entries first, so there is exactly one purge
    /// implementation and an interrupted sweep resumes from `/.Trash/.pending`
    /// instead of from an in-memory queue.
    pub fn empty_trash0(&self, wait: bool) -> FsResult<(u64, DeleteResult)> {
        if !wait {
            let accepted = self.stage_trash_for_purge()?;
            self.prune_empty_trash_checkpoints()?;
            return Ok((accepted, DeleteResult::new()));
        }

        // Hold the drain lock across staging and draining: the background
        // purger must not reclaim an entry between the rename that stages it and
        // the drain that has to report its totals.
        let _guard = self.lock_pending_drain();
        let accepted = self.stage_trash_for_purge()?;
        match self.drain_pending_trash_owned()? {
            Some(res) => {
                self.prune_empty_trash_checkpoints()?;
                Ok((accepted, res))
            }
            // The master was demoted mid-sweep. The staged entries stay in the
            // durable pending directory for the next active master, but this
            // call cannot report the blocking totals the caller waits for, so it
            // must fail retryably instead of caching a success with zero counts.
            None => err_ext!(FsError::not_leader(
                "empty-trash lost leadership before the staged entries were reclaimed"
            )),
        }
    }

    /// Empties the recycle bin synchronously, keeping the pre-async contract.
    pub fn empty_trash(&self) -> FsResult<DeleteResult> {
        let (_, res) = self.empty_trash0(true)?;
        Ok(res)
    }

    pub fn free<T: AsRef<str>>(&self, path: T, recursive: bool) -> FsResult<FreeResult> {
        self.check_mount_write(path.as_ref())?;
        self.reject_bind_root_mutation(path.as_ref())?;
        let mut fs_dir = self.fs_dir.write();
        // Re-check both under the lock, like delete and rename: a bind that
        // commits in between would make this path a view root.
        self.check_mount_write(path.as_ref())?;
        self.reject_bind_root_mutation(path.as_ref())?;
        let inp = self.resolve_path(&fs_dir, path.as_ref())?;
        Self::check_not_reserved_path(inp.path())?;

        let mut free_res = fs_dir.free(&inp, recursive)?;
        drop(fs_dir);

        self.remove_worker_blocks(&DeleteResult {
            inodes: 0,
            bytes: 0,
            blocks: std::mem::take(&mut free_res.blocks),
            trashed: false,
            purge_pending: false,
        });

        Ok(free_res)
    }

    pub fn rename<T: AsRef<str>>(&self, src: T, dst: T, flags: RenameFlags) -> FsResult<bool> {
        let src = src.as_ref();
        let dst = dst.as_ref();
        self.check_mount_write(src)?;
        self.check_mount_write(dst)?;

        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(src)?;
        self.check_mount_write(dst)?;
        self.reject_bind_root_mutation(src)?;
        self.reject_bind_root_mutation(dst)?;
        let src_inp = self.resolve_path(&fs_dir, src)?;
        let dst_inp = self.resolve_path(&fs_dir, dst)?;

        Self::check_not_reserved_path(src_inp.path())?;
        Self::check_not_reserved_path(dst_inp.path())?;

        let src_canonical = src_inp.canonical_path();
        let dst_canonical = dst_inp.canonical_path();

        if src_inp.is_root() {
            return err_box!("Cannot rename root path");
        }

        // A same-path rename is a no-op even when the path is a view source
        // root, so answer it before the source guard.
        if src_canonical == dst_canonical {
            return Ok(false);
        }

        self.reject_bind_source_mutation(src_canonical)?;
        self.reject_bind_source_mutation(dst_canonical)?;

        let src_mid = self.mount_table.covering_mount_id(src_canonical)?;
        let dst_mid = self.mount_table.covering_mount_id(dst_canonical)?;
        if src_mid != dst_mid {
            return err_ext!(FsError::cross_device(format!(
                "cannot rename {} to {} across mounts",
                src_inp.path(),
                dst_inp.path()
            )));
        }

        // dst cannot be in the src directory, /a/b -> /a/b/c is not allowed (POSIX EINVAL).
        if let Some(rest) = dst_canonical.strip_prefix(src_canonical) {
            if rest.starts_with(PATH_SEPARATOR) {
                return err_ext!(FsError::invalid_argument(format!(
                    "cannot rename {} to {}: destination is under source",
                    src, dst
                )));
            }
        }

        // EXCHANGE also rejects src under dst (/a/b <-> /a would make /a its own descendant).
        if flags.exchange_mode() {
            if let Some(rest) = src_canonical.strip_prefix(dst_canonical) {
                if rest.starts_with(PATH_SEPARATOR) {
                    return err_ext!(FsError::invalid_argument(format!(
                        "cannot exchange {} with {}: source is under destination",
                        src, dst
                    )));
                }
            }
        }

        // Exchange reuses both existing names; a normal rename writes the
        // destination path.
        if !flags.exchange_mode() {
            self.check_path_length(dst_canonical)?;
        }
        if let Some(del_res) = fs_dir.rename(&src_inp, &dst_inp, flags)? {
            self.remove_worker_blocks(&del_res);
        }

        Ok(true)
    }

    pub fn create<T: AsRef<str>>(&self, path: T, create_parent: bool) -> FsResult<FileStatus> {
        let ctx = CreateFileOpts::with_create(create_parent);
        self.create_with_opts(path, ctx, OpenFlags::new_create().set_overwrite(true))
    }

    fn cache_creation_tracker(&self) -> parking_lot::MutexGuard<'_, NewCacheFiles> {
        let mut tracker = self.new_cache_files.lock();
        let term = (
            self.master_monitor.term(),
            self.master_monitor
                .follower_readiness_snapshot()
                .leadership_epoch,
        );
        if tracker.term != Some(term) {
            tracker.files.clear();
            tracker.prune_queue.clear();
            tracker.term = Some(term);
        }
        tracker
    }

    fn invalidate_cache_completion(&self, file: &InodeFile) {
        // Dropping the sole strong lease revokes even frozen batches. Native
        // and already-invalidated inodes take one map lookup and no wm lock.
        if self.conf.read_cache_reservation_enabled {
            self.cache_creation_tracker().files.remove(&file.id);
        }
    }

    /// Capture identity under the namespace lock, without retaining its lease.
    fn cache_completion(&self, file: &InodeFile) -> Option<CacheCompletion> {
        if !self.conf.read_cache_reservation_enabled
            || !self.master_monitor.is_active()
            || !file.is_complete()
            || !file.storage_policy.both_exists()
            || file.nlink() != 1
            || file.storage_policy.ttl_action != TtlAction::Delete
        {
            return None;
        }
        let tracker = self.cache_creation_tracker();
        let entry = tracker.files.get(&file.id)?;
        if !entry.closed || entry.published {
            return None;
        }
        Some(CacheCompletion {
            inode_id: file.id,
            lease: Arc::downgrade(&entry.lease),
            epoch: tracker.term?,
        })
    }

    /// Loaders publish UFS mtime with CompleteFile or SetAttr after rename.
    /// Neither the namespace nor tracker guard may be held while waiting on wm.
    fn publish_cache_completion(&self, completion: CacheCompletion) -> FsResult<()> {
        let skipped = || {
            if let Ok(metrics) = Master::get_metrics() {
                metrics
                    .read_cache_reservation
                    .skip(ReadCacheSkipReason::PublicationInvalidated, 1);
            }
        };
        #[cfg(test)]
        read_cache_tracker_tests::publication_hook(self, 0);

        let fs_dir = self.fs_dir.read();
        let Some(InodeView::File(file)) = fs_dir.store.get_inode(completion.inode_id, None)? else {
            skipped();
            return Ok(());
        };
        let Some(current) = self.cache_completion(&file) else {
            skipped();
            return Ok(());
        };
        if current.epoch != completion.epoch || !current.lease.ptr_eq(&completion.lease) {
            skipped();
            return Ok(());
        }
        // One iterator for database-backed blocks; inline metadata remains
        // authoritative, including empty inline location lists.
        let locations = fs_dir.store.get_file_locations_with_inline(&file)?;
        {
            let mut tracker = self.cache_creation_tracker();
            if tracker.term != Some(completion.epoch) {
                skipped();
                return Ok(());
            }
            let Some(entry) = tracker.files.get_mut(&file.id) else {
                skipped();
                return Ok(());
            };
            if entry.published || !Arc::downgrade(&entry.lease).ptr_eq(&completion.lease) {
                skipped();
                return Ok(());
            }
            entry.published = true;
        }
        drop(fs_dir);

        #[cfg(test)]
        read_cache_tracker_tests::publication_hook(self, 1);

        let mut wm = self.worker_manager.write();
        let epoch = (
            self.master_monitor.term(),
            self.master_monitor
                .follower_readiness_snapshot()
                .leadership_epoch,
        );
        if !self.master_monitor.is_active() || epoch != completion.epoch {
            skipped();
            return Ok(());
        }
        let Some(lease) = completion.lease.upgrade() else {
            skipped();
            return Ok(());
        };
        let mut prepared_workers = HashSet::new();
        for (block_id, locs) in locations {
            for loc in locs {
                if loc.storage_type == StorageType::SpdkDisk {
                    continue;
                }
                if let Some(worker) = wm.worker_map.workers.get_mut(&loc.worker_id) {
                    if prepared_workers.insert(loc.worker_id) {
                        worker.prepare_read_cache_proof(epoch);
                    }
                    worker.enroll_read_cache_credit(block_id, &lease);
                }
            }
        }
        // Drain once per worker already visited above; do not scan the cluster.
        if let Ok(metrics) = Master::get_metrics() {
            for id in prepared_workers {
                if let Some(worker) = wm.worker_map.workers.get_mut(&id) {
                    metrics
                        .read_cache_reservation
                        .record(worker.take_read_cache_reservation_events());
                }
            }
        }
        #[cfg(test)]
        read_cache_tracker_tests::publication_hook(self, 2);
        // A concurrent mutation may have removed the tracker's strong lease.
        // Drop our temporary reference BEFORE wm unlocks: heartbeat confirmation
        // must never observe eligibility kept alive only by this publisher.
        drop(lease);
        drop(wm);
        #[cfg(test)]
        read_cache_tracker_tests::publication_hook(self, 3);
        Ok(())
    }

    fn truncate(&self, fs_dir: &mut FsDir, inp: &InodePath, opts: CreateFileOpts) -> FsResult<()> {
        // `open_file` with O_TRUNC reaches `InodeFile::overwrite` without going
        // through `create_with_opts`, so the stored-width check must run here too.
        InodeFile::check_storable(&opts)?;
        if let Some(inode) = inp.get_last_inode() {
            self.invalidate_cache_completion(inode.as_file_ref()?);
        }
        let clean_result = fs_dir.overwrite_file(inp, opts)?;
        if !clean_result.blocks.is_empty() {
            self.remove_worker_blocks(&clean_result);
        }
        Ok(())
    }

    pub fn create_with_opts<T: AsRef<str>>(
        &self,
        path: T,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> FsResult<FileStatus> {
        if !flags.create() {
            return err_box!("create_with_opts requires O_CREAT flag");
        }
        let path = path.as_ref();

        self.check_mount_write(path)?;

        if opts.replicas < self.conf.min_replication || opts.replicas >= self.conf.max_replication {
            return err_box!(
                "The replica number {} needs to be between {} and {}",
                opts.replicas,
                self.conf.min_replication,
                self.conf.max_replication
            );
        }

        if opts.block_size < self.conf.min_block_size || opts.block_size >= self.conf.max_block_size
        {
            return err_box!(
                "Block size needs to be between {} and {}",
                self.conf.min_block_size,
                self.conf.max_block_size
            );
        }

        // The configured bounds can be wider than what an inode stores
        // (`max_block_size` defaults to 100 GiB, an inode holds a `u32`).
        InodeFile::check_storable(&opts)?;

        let mut fs_dir = self.fs_dir.write();
        // One snapshot: re-check the view gate under the namespace lock.
        self.check_mount_write(path)?;
        self.master_monitor.check_serving()?;
        let inp = self.resolve_path(&fs_dir, path)?;
        Self::check_not_reserved_path(inp.path())?;

        let last_inode = inp.get_last_inode();
        if last_inode.is_none() {
            self.check_path_length(inp.canonical_path())?;
        }
        if let Some(inode) = &last_inode {
            if inode.is_dir() {
                return err_box!("{}  already exists as a dir", inp.path());
            }

            if flags.exclusive() {
                return err_ext!(FsError::file_exists(inp.path()));
            }
        }

        if !opts.create_parent {
            Self::check_parent(&inp)?;
        }

        let newly_created = self.conf.read_cache_reservation_enabled
            && last_inode.is_none()
            && !opts.sync_ufs_meta
            && opts.storage_policy.ttl_action == TtlAction::Delete;
        let inp = if let Some(inode) = last_inode.as_ref() {
            if flags.overwrite() {
                if opts.sync_ufs_meta {
                    // A resync plan comes from a directory listing that can be
                    // minutes old. Re-check under the lock: an inode that
                    // started writing, has a local version the journal has not
                    // exported yet, is shared by another name, or no longer
                    // carries the snapshot the plan was built from, must keep
                    // its blocks.
                    let file = inode.as_file_ref()?;
                    if file.nlink() > 1 {
                        return err_box!(
                            "refusing a resync overwrite of {}: the inode has {} links",
                            inp.path(),
                            file.nlink()
                        );
                    }
                    if !file.is_complete() || file.storage_policy.ufs_mtime == 0 {
                        return err_box!(
                            "refusing a resync overwrite of {}: the Curvine inode is \
                             still being written or has an unexported version",
                            inp.path()
                        );
                    }
                    if let Some(expected) = opts.expected_ufs_mtime {
                        if file.storage_policy.ufs_mtime != expected {
                            return err_box!(
                                "refusing a resync overwrite of {}: the UFS snapshot \
                                 changed (have {}, planned {})",
                                inp.path(),
                                file.storage_policy.ufs_mtime,
                                expected
                            );
                        }
                    }
                    if let Some(expected) = opts.expected_len {
                        if file.len != expected {
                            return err_box!(
                                "refusing a resync overwrite of {}: the length changed \
                                 (have {}, planned {})",
                                inp.path(),
                                file.len,
                                expected
                            );
                        }
                    }
                }
                self.truncate(&mut fs_dir, &inp, opts)?;
            } else {
                return err_ext!(FsError::file_exists(inp.path()));
            }
            inp
        } else {
            // A rewrite planned to replace an existing inode. If it vanished
            // (deleted or renamed since the listing), creating a fresh inode
            // would drop the expected-snapshot check and could shadow whatever
            // now occupies the path; make the walk re-plan instead.
            if opts.sync_ufs_meta && flags.overwrite() && opts.expected_ufs_mtime.is_some() {
                return err_box!(
                    "refusing a resync overwrite of {}: the planned inode is gone; re-run the resync",
                    inp.path()
                );
            }
            fs_dir.create_file(inp, opts)?
        };

        let status = fs_dir.file_status(&inp)?;
        if newly_created {
            let events = self.cache_creation_tracker().insert(status.id);
            if let Ok(metrics) = Master::get_metrics() {
                metrics.read_cache_reservation.record(events);
            }
        }

        Ok(status)
    }

    pub fn open_file<T: AsRef<str>>(
        &self,
        path: T,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> FsResult<FileBlocks> {
        let path = path.as_ref();

        if flags.read_only() {
            if flags.truncate() {
                return err_box!("cannot combine O_RDONLY with O_TRUNC");
            }
            if flags.create() {
                return err_box!("cannot combine O_RDONLY with O_CREAT");
            }
            return self.get_block_locations(path);
        }

        self.check_mount_write(path)?;
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(path)?;
        let inp = self.resolve_path(&fs_dir, path)?;
        Self::check_not_reserved_path(inp.path())?;

        let inode = match inp.get_last_inode() {
            None => {
                return if flags.create() {
                    drop(fs_dir);
                    let status = self.create_with_opts(path, opts, flags)?;
                    Ok(FileBlocks::new(status, vec![]))
                } else {
                    err_ext!(FsError::file_not_found(inp.path()))
                }
            }

            Some(inode) => {
                if inode.is_dir() {
                    return err_box!("{} is a directory", inp.path());
                }
                // O_CREAT | O_EXCL must create the file. An existing one is rejected
                // under the lock that resolved the path, before any truncate or reopen.
                if flags.create() && flags.exclusive() {
                    return err_ext!(FsError::file_exists(inp.path()));
                }
                inode
            }
        };

        if flags.truncate() {
            self.truncate(&mut fs_dir, &inp, opts)?;
            let status = fs_dir.file_status(&inp)?;
            return Ok(FileBlocks::new(status, vec![]));
        }

        self.invalidate_cache_completion(inode.as_file_ref()?);
        let status = fs_dir.reopen_file(&inp, opts.client_name)?;
        let file = inode.as_file_ref()?;
        let blocks = if !file.blocks.is_empty() {
            // The opener may write any returned block, including one still
            // pre-allocated by its creator, so that creator may no longer
            // release it.
            self.forget_pre_alloc(file.blocks.iter().map(|v| v.id));
            self.get_block_locs(path, &fs_dir, file)?
        } else {
            vec![]
        };
        Ok(FileBlocks::new(status, blocks))
    }

    pub fn file_status<T: AsRef<str>>(&self, path: T) -> FsResult<FileStatus> {
        self.file_status_by_id(path, None)
    }

    pub fn file_status_by_id<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
    ) -> FsResult<FileStatus> {
        let path = path.as_ref();
        let fs_dir = self.fs_dir.read();
        if inode_id.is_none_or(|id| id <= 0) {
            let inp = self.resolve_path(&fs_dir, path)?;
            return match inp.get_last_inode() {
                Some(inode) => Ok(inode.to_file_status(path)?),
                None => {
                    // A missing path over the namespace limit can never be
                    // created, so report ENAMETOOLONG instead of ENOENT. Paths
                    // that already exist (written before the limit) are served
                    // above, so stat/rename/delete cleanup is not blocked.
                    self.check_path_length(inp.canonical_path())?;
                    err_ext!(FsError::file_not_found(path))
                }
            };
        }
        let inode = self.resolve_file_inode_at(&fs_dir, path, inode_id)?;
        Ok(inode.to_file_status(path)?)
    }

    /// Resolve the namespace entry a file handle names, for the NFS export
    /// profile.
    ///
    /// A file handle carries only `(fsid, nodeid, generation)`; the kernel asks
    /// the daemon for `LOOKUP(nodeid, ".")` whenever its dentry cache is cold,
    /// and the daemon needs the *current* path of that inode. This resolver
    /// answers that question and nothing else:
    ///
    /// * The chain is rebuilt from the inode's parent links and every
    ///   `(parent, name) -> id` edge is proven live, so an unlinked name can
    ///   never resolve to a replacement entry that happens to reuse the path
    ///   ([`FsDir::resolve_live_inode_path`]).
    /// * `scope_path`/`scope_id` pin the export root. A path that no longer
    ///   resolves to the pinned inode means the dataset behind the export was
    ///   replaced, and an inode outside that root is out of scope; both fail
    ///   with the stale verdict (`FsError::file_expired`).
    /// * The returned chain runs from the export root down to the inode, with
    ///   view-mapped (client-usable) paths, so the daemon can rebuild the
    ///   ancestor chain without a second round trip.
    ///
    /// The whole answer is produced under one namespace read lock, so the
    /// edges it proves cannot move between the proof and the statuses.
    pub fn resolve_export_inode(
        &self,
        inode_id: i64,
        scope_id: Option<i64>,
        scope_path: Option<&str>,
    ) -> FsResult<Vec<FileStatus>> {
        if inode_id <= 0 {
            return err_ext!(FsError::file_expired(format!(
                "inode_id={} is not a backend inode id",
                inode_id
            )));
        }
        if scope_id.is_some_and(|id| id <= 0) {
            return err_ext!(FsError::file_expired(format!(
                "scope_id must be a backend inode id, got {:?}",
                scope_id
            )));
        }

        let fs_dir = self.fs_dir.read();

        self.master_monitor.check_serving()?;

        let (scope_inode_id, alias) = match (scope_id, scope_path) {
            (Some(scope_id), Some(scope_path)) => {
                let (canonical, alias) = self.canonical_for(scope_path)?;
                let inp = InodePath::resolve(fs_dir.root_ptr(), &canonical, &fs_dir.store)?;
                // An unresolved tail leaves a prefix of the path here, and its
                // last inode is an ancestor of the pinned root, not the root.
                if inp.inodes.len() != inp.components.len() {
                    return err_ext!(FsError::file_expired(format!(
                        "export root {} no longer exists",
                        scope_path
                    )));
                }
                let Some(root) = inp.get_last_inode() else {
                    return err_ext!(FsError::file_expired(format!(
                        "export root {} no longer exists",
                        scope_path
                    )));
                };
                if root.id() != scope_id {
                    return err_ext!(FsError::file_expired(format!(
                        "export root {} now resolves to inode {} (pinned {})",
                        scope_path,
                        root.id(),
                        scope_id
                    )));
                }
                (Some(scope_id), alias)
            }
            (scope_id, None) => (scope_id, None),
            (None, Some(_)) => {
                return err_ext!(FsError::invalid_argument(
                    "export scope_path requires scope_id"
                ))
            }
        };

        // Rebuild and prove the live ancestry by id, then resolve the same path
        // through the authoritative in-memory tree so the statuses (including
        // directory child counts) come from the live nodes. A canonical name
        // that was unlinked may answer through a surviving hard link.
        let canonical =
            fs_dir.resolve_live_inode_path_or_alias(inode_id, MAX_EXPORT_CHAIN_DEPTH)?;
        Self::check_not_staging_path(&canonical)?;
        let inp = InodePath::resolve(fs_dir.root_ptr(), &canonical, &fs_dir.store)?;
        let Some(target) = inp.get_last_inode() else {
            return err_ext!(FsError::file_expired(format!(
                "inode_id={} resolved to {} but the path is empty",
                inode_id, canonical
            )));
        };
        if target.id() != inode_id {
            return err_ext!(FsError::file_expired(format!(
                "inode_id={} resolved to inode {} through {}",
                inode_id,
                target.id(),
                canonical
            )));
        }

        let ids: Vec<i64> = inp.inodes.iter().map(|inode| inode.id()).collect();
        let start = match scope_inode_id {
            Some(scope_id) => match ids.iter().position(|id| *id == scope_id) {
                Some(pos) => pos,
                None => {
                    return err_ext!(FsError::file_expired(format!(
                        "inode_id={} is outside export scope inode {}",
                        inode_id, scope_id
                    )));
                }
            },
            None => 0,
        };

        let mut chain = Vec::with_capacity(ids.len() - start);
        let mut canonical_path = String::new();
        for (idx, inode) in inp.inodes.iter().enumerate() {
            let inode = inode.as_ref();
            if idx == 0 {
                canonical_path.push_str(PATH_SEPARATOR);
            } else {
                if canonical_path != PATH_SEPARATOR {
                    canonical_path.push_str(PATH_SEPARATOR);
                }
                canonical_path.push_str(inode.name());
            }
            if idx < start {
                continue;
            }
            let path = match &alias {
                Some(alias) => alias.display_path(&canonical_path),
                None => canonical_path.clone(),
            };
            chain.push(inode.to_file_status(&path)?);
        }
        Ok(chain)
    }

    pub fn exists<T: AsRef<str>>(&self, path: T) -> FsResult<bool> {
        let fs_dir = self.fs_dir.read();
        let inp = self.resolve_path_raw(&fs_dir, path.as_ref())?;
        if trash::is_staging_path(inp.path()) {
            return Ok(false);
        }
        Ok(inp.get_last_inode().is_some())
    }

    /// Lists a directory by its literal path. Glob metacharacters (`*`, `?`,
    /// `[`) are file-name characters here; use [`Self::glob_status`] to expand
    /// a pattern.
    pub fn list_status<T: AsRef<str>>(&self, path: T) -> FsResult<Vec<FileStatus>> {
        let fs_dir = self.fs_dir.read();
        let inp = self.resolve_path(&fs_dir, path.as_ref())?;
        let statuses = fs_dir.list_status(&inp)?;
        let statuses = Self::hide_pending(inp.path(), statuses);
        let (statuses, _) =
            self.merge_mount_roots(&fs_dir, &inp, statuses, false, &ListOptions::default());
        Ok(statuses)
    }

    /// Adds the roots of the mounts that sit directly under `inp` to a listing of it.
    ///
    /// A mount root is not a child of its parent in the inode tree: a bind view is an alias of the
    /// source inode, which already has a parent, and a directory cannot have two. The mount table
    /// alone knows that the name exists there, so a literal listing of the parent would omit it
    /// (`ls /staging`), although a lookup of the name resolves it (`ls /staging/<view>`). The
    /// added entry carries the display path of the listing, so a listing through a view shows the
    /// mounts below the source under the view's prefix.
    ///
    /// The status is the mount root's if the inode tree already holds it, and a synthetic directory
    /// entry otherwise: a listing never reaches the UFS for an entry that the node has not
    /// materialized.
    fn merge_mount_roots(
        &self,
        fs_dir: &FsDir,
        inp: &InodePath,
        statuses: Vec<FileStatus>,
        has_more: bool,
        opts: &ListOptions,
    ) -> (Vec<FileStatus>, bool) {
        if !inp.is_full()
            || inp
                .get_last_inode()
                .map(|inode| !inode.is_dir())
                .unwrap_or(true)
        {
            return (statuses, has_more);
        }
        let canonical_dir = inp.canonical_path().trim_end_matches(PATH_SEPARATOR);
        if !self.mount_table.has_mount_children(canonical_dir) {
            return (statuses, has_more);
        }
        let display_dir = inp.path().trim_end_matches(PATH_SEPARATOR);
        let present: HashSet<&str> = statuses.iter().map(|status| status.name.as_str()).collect();
        let mut roots: Vec<FileStatus> = self
            .mount_table
            .get_mount_table()
            .unwrap_or_default()
            .into_iter()
            .filter_map(|mount| {
                let (parent, name) = mount.cv_path.rsplit_once(PATH_SEPARATOR)?;
                if name.is_empty() || parent != canonical_dir || present.contains(name) {
                    return None;
                }
                if let Some(start_after) = opts.start_after.as_deref() {
                    if name <= start_after {
                        return None;
                    }
                }
                let mut status = self
                    .mount_root_status(fs_dir, &mount.cv_path)
                    .unwrap_or_else(|| {
                        // Not materialized: a directory entry with no inode id, which the client
                        // numbers itself, exactly as it does for any other entry without one.
                        let mut status = FileStatus::with_name(0, name.to_string(), true);
                        status.mode = 0o755;
                        status
                    });
                status.name = name.to_string();
                status.path = format!("{}{}{}", display_dir, PATH_SEPARATOR, name);
                Some(status)
            })
            .collect();
        if roots.is_empty() {
            return (statuses, has_more);
        }
        roots.extend(statuses);
        roots.sort_by(|left, right| left.name.cmp(&right.name));
        let has_more = match opts.limit {
            Some(limit) if roots.len() > limit => {
                roots.truncate(limit);
                true
            }
            _ => has_more,
        };
        (roots, has_more)
    }

    /// The status of a mount root when the inode tree already holds the path it resolves to.
    /// A bind view resolves to its source, which a cache-mode mount may not have materialized yet.
    /// Never reaches the UFS: a listing must not depend on a remote call.
    fn mount_root_status(&self, fs_dir: &FsDir, cv_path: &str) -> Option<FileStatus> {
        let path = curvine_fs_api::Path::from_str(cv_path).ok()?;
        let (canonical, _) = self.mount_table.canonical_cv_path(&path).ok()?;
        let inp = InodePath::resolve(fs_dir.root_ptr(), &canonical, &fs_dir.store).ok()?;
        if !inp.is_full() {
            return None;
        }
        fs_dir.file_status(&inp).ok()
    }

    /// Expands a glob pattern and returns the matched entries themselves
    /// (not their children). A literal path returns its own status.
    pub fn glob_entries<T: AsRef<str>>(&self, path: T) -> FsResult<Vec<FileStatus>> {
        let path = path.as_ref();
        let (is_pattern, _, literal) = curvine_fs_api::glob::parse_glob(path);
        if !is_pattern {
            return Ok(vec![self.file_status(literal)?]);
        }
        let fs_dir = self.fs_dir.read();
        let (pattern, alias) = self.canonical_for(path)?;
        let mut paths = Self::resolve_path_by_glob_pattern(&fs_dir, &pattern)?;
        if let Some(alias) = alias {
            for matched in &mut paths {
                matched.set_display_alias(alias.clone());
            }
        }
        let mut entries = Vec::new();
        for p in &paths {
            if trash::is_staging_path(p.path()) {
                continue;
            }
            entries.push(fs_dir.file_status(p)?);
        }
        Ok(entries)
    }

    /// Expands a glob pattern and lists every match. This is the explicit
    /// pattern entry point; `list_status`/`list_options` stay literal. A path
    /// without a pattern is exactly [`Self::list_status`], including its
    /// `FileNotFound` for a missing path and an empty listing for an empty dir.
    pub fn glob_status<T: AsRef<str>>(&self, path: T) -> FsResult<Vec<FileStatus>> {
        let path = path.as_ref();
        let (is_pattern, _, literal) = curvine_fs_api::glob::parse_glob(path);
        if !is_pattern {
            return self.list_status(literal);
        }
        let fs_dir = self.fs_dir.read();
        let (pattern, alias) = self.canonical_for(path)?;
        let mut paths = Self::resolve_path_by_glob_pattern(&fs_dir, &pattern)?;
        if let Some(alias) = alias {
            for matched in &mut paths {
                matched.set_display_alias(alias.clone());
            }
        }
        let mut all_statuses = Vec::new();
        for path in &paths {
            if trash::is_staging_path(path.path()) {
                continue;
            }
            let statuses = fs_dir.list_status(path)?;
            all_statuses.extend(Self::hide_pending(path.path(), statuses));
        }
        Ok(all_statuses)
    }

    fn list_options_at(
        &self,
        fs_dir: &FsDir,
        inp: &InodePath,
        opts: &ListOptions,
    ) -> FsResult<ListResult> {
        // `hide_pending` strips the `.pending`/`.purging` staging entries
        // from a `/.Trash` page after the limit is applied, so a full raw
        // page can come back short. `has_more` tells paging callers the
        // truth, and over-fetching still keeps the page itself exact for
        // callers that only look at its length.
        let (statuses, has_more) = match opts.limit {
            Some(limit) if inp.path() == trash::TRASH_ROOT => {
                let mut fetch_opts = opts.clone();
                fetch_opts.limit = Some(limit.saturating_add(2));
                let res = fs_dir.list_options(inp, &fetch_opts)?;
                let mut visible = Self::hide_pending(inp.path(), res.statuses);
                let trimmed = visible.len() > limit;
                visible.truncate(limit);
                (visible, res.has_more || trimmed)
            }
            _ => {
                let res = fs_dir.list_options(inp, opts)?;
                (Self::hide_pending(inp.path(), res.statuses), res.has_more)
            }
        };
        let (statuses, has_more) = self.merge_mount_roots(fs_dir, inp, statuses, has_more, opts);
        Ok(ListResult { statuses, has_more })
    }

    /// Lists one page plus whether more entries follow it. The page can be
    /// shorter than `limit` when `/.Trash` staging dirs were hidden, so callers
    /// cannot infer the end from its length; `has_more` answers it.
    ///
    /// Like [`Self::list_status`], the path is literal: glob metacharacters are
    /// file-name characters, not a pattern (use [`Self::glob_status`]).
    pub fn list_options<T: AsRef<str>>(&self, path: T, opts: ListOptions) -> FsResult<ListResult> {
        let fs_dir = self.fs_dir.read();
        let inp = self.resolve_path(&fs_dir, path.as_ref())?;
        self.list_options_at(&fs_dir, &inp, &opts)
    }

    /// Resolves a client-supplied path. `/.Trash/.pending` and
    /// `/.Trash/.purging` are master-owned staging for deletes and reclamation,
    /// so they resolve as missing: clients can neither stat, list, open, rename
    /// nor synchronously delete them.
    /// Internal reclamation goes through `FsDir` directly and is not affected.
    fn resolve_path(&self, fs_dir: &FsDir, path: &str) -> FsResult<InodePath> {
        let inp = self.resolve_path_raw(fs_dir, path)?;
        Self::check_not_staging_path(inp.canonical_path())?;
        Ok(inp)
    }

    fn resolve_path_raw(&self, fs_dir: &FsDir, path: &str) -> FsResult<InodePath> {
        if !self.mount_table.path_is_under_bind_view(path) {
            return Ok(InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store)?);
        }
        let (canonical, alias) = self.canonical_for(path)?;
        let mut inp = InodePath::resolve(fs_dir.root_ptr(), &canonical, &fs_dir.store)?;
        if let Some(alias) = alias {
            inp.set_display_alias(alias);
        }
        Ok(inp)
    }

    /// Map a view path to the source path. The mount table is read from its
    /// lock-free snapshot, so this is safe while `fs_dir` is held (never take
    /// the table lock here: mount writers hold it while waiting on `fs_dir`).
    fn canonical_for(&self, path: &str) -> FsResult<(String, Option<ViewAlias>)> {
        if !self.mount_table.path_is_under_bind_view(path) {
            return Ok((path.to_string(), None));
        }
        let parsed = curvine_fs_api::Path::from_str(path)?;
        if !parsed.is_cv() {
            return Ok((path.to_string(), None));
        }
        let (canonical, view) = self.mount_table.canonical_cv_path(&parsed)?;
        Ok((
            canonical,
            view.map(|view| ViewAlias {
                view_prefix: view.view_path,
                source_prefix: view.source_path,
            }),
        ))
    }

    /// Reject a mutation addressed through a read-only bind view. Keyed on the
    /// original path (before canonicalization), so a direct write to the source
    /// stays allowed and only the view's policy applies.
    /// Deleting, renaming or freeing a bind view's root would operate on the
    /// shared source tree (and, in fs_mode, its UFS root). Require unmounting
    /// the view instead.
    fn reject_bind_root_mutation(&self, path: &str) -> FsResult<()> {
        if !self.mount_table.path_is_under_bind_view(path) {
            return Ok(());
        }
        let parsed = curvine_fs_api::Path::from_str(path)?;
        if !parsed.is_cv() {
            return Ok(());
        }
        let Some(mnt) = self.mount_table.covering_mount(&parsed)? else {
            return Ok(());
        };
        if mnt.bind_of.is_some()
            && curvine_fs_api::Path::from_str(&mnt.cv_path)?.path() == parsed.path()
        {
            return err_box!(
                "{} is a bind view root; unmount the view instead",
                mnt.cv_path
            );
        }
        Ok(())
    }

    /// Reject deleting/renaming a subdirectory view's source root or one of
    /// its ancestors. Removing the root dangles every path through the view;
    /// renaming it lets a later same-named directory silently re-target the
    /// view while its UFS side still points at the old objects. Descendants of
    /// the source root stay mutable.
    fn reject_bind_source_mutation(&self, canonical_path: &str) -> FsResult<()> {
        if let Some(view_path) = self.mount_table.bind_view_source_ancestor(canonical_path)? {
            return err_box!(
                "{} is, or contains, the source of bind view {}; unmount the view first",
                canonical_path,
                view_path
            );
        }
        Ok(())
    }

    fn check_mount_write(&self, path: &str) -> FsResult<()> {
        if !self.mount_table.path_is_under_bind_view(path) {
            return Ok(());
        }
        let parsed = curvine_fs_api::Path::from_str(path)?;
        if !parsed.is_cv() {
            return Ok(());
        }
        let Some(mnt) = self.mount_table.covering_mount(&parsed)? else {
            return Ok(());
        };
        if mnt.bind_of.is_some() && mnt.access_mode.is_read_only() {
            return err_ext!(FsError::read_only_msg(format!(
                "write through read-only bind view {}",
                mnt.cv_path
            )));
        }
        Ok(())
    }

    fn check_not_staging_path(path: &str) -> FsResult<()> {
        if trash::is_staging_path(path) {
            return err_ext!(FsError::file_not_found(path));
        }
        Ok(())
    }

    /// Drops the staging directories from a listing of `/.Trash`.
    fn hide_pending(dir_path: &str, mut statuses: Vec<FileStatus>) -> Vec<FileStatus> {
        if dir_path == trash::TRASH_ROOT {
            statuses.retain(|status| {
                status.name != trash::TRASH_PENDING_NAME && status.name != trash::TRASH_PURGING_NAME
            });
        }
        statuses
    }

    fn check_not_reserved_path(path: &str) -> FsResult<()> {
        if trash::is_reserved_path(path) {
            return err_ext!(FsError::invalid_argument(format!(
                "{} is reserved for the recycle bin",
                path
            )));
        }
        Ok(())
    }

    // NUL-prefixed keys are master-owned (ctime, trash markers) and never
    // surface in FileStatus, so a client cannot legitimately send them. The
    // check itself lives on `FsDir` so every client-facing writer shares it.
    fn check_not_internal_x_attr(opts: &SetAttrOpts) -> FsResult<()> {
        FsDir::check_not_internal_x_attr(opts)
    }

    fn resolve_path_by_glob_pattern(fs_dir: &FsDir, path: &str) -> CommonResult<Vec<InodePath>> {
        InodePath::resolve_for_glob_pattern(fs_dir.root_ptr(), path, &fs_dir.store)
    }

    pub fn check_path_length(&self, path: &str) -> FsResult<()> {
        if path.len() > self.conf.max_path_len {
            return Err(FsError::name_too_long(format!(
                "path is {} bytes, limit {}",
                path.len(),
                self.conf.max_path_len
            )));
        }

        let depth = path
            .split(PATH_SEPARATOR)
            .filter(|part| !part.is_empty())
            .count();
        if depth > self.conf.max_path_depth {
            return Err(FsError::name_too_long(format!(
                "path has {depth} components, limit {}",
                self.conf.max_path_depth
            )));
        }

        Ok(())
    }

    pub fn validate_add_block(
        file: &InodeFile,
        client_addr: &ClientAddress,
        previous: Option<&CommitBlock>,
    ) -> FsResult<ValidateAddBlock> {
        if let Some(v) = previous {
            if v.block_len != file.block_size as i64 {
                return err_box!(
                    "The block size is incorrect, block size: {}, commit block length: {}",
                    file.block_size,
                    v.block_len
                );
            }
        }

        let res = ValidateAddBlock {
            replicas: file.replicas as u16,
            block_size: file.block_size as i64,
            storage_policy: file.storage_policy.clone(),
            client_host: client_addr.hostname.clone(),
        };

        Ok(res)
    }

    pub fn choose_worker(
        &self,
        inp: &InodePath,
        client_addr: ClientAddress,
        exclude_workers: Vec<u32>,
    ) -> FsResult<Vec<WorkerAddress>> {
        let mut inode = try_option!(inp.get_last_inode(), "File {} not exists", inp.path());
        let file = inode.as_file_mut()?;
        self.choose_worker_for_file(file, client_addr, exclude_workers)
    }

    pub fn choose_worker_for_file(
        &self,
        file: &InodeFile,
        client_addr: ClientAddress,
        exclude_workers: Vec<u32>,
    ) -> FsResult<Vec<WorkerAddress>> {
        let mut wm = self.worker_manager.write();
        let validate_block = Self::validate_add_block(file, &client_addr, None)?;
        let choose_ctx = ChooseContext::with_block(validate_block, exclude_workers);
        Ok(wm.choose_worker(choose_ctx)?)
    }

    pub fn create_locate_block(
        &self,
        path: impl AsRef<str>,
        block: ExtendedBlock,
        locs: &[BlockLocation],
    ) -> FsResult<LocatedBlock> {
        self.worker_manager
            .read()
            .create_locate_block(path, block, locs)
    }

    /// Alias-aware inode lookup for client paths. `inode_id` requests keep the
    /// caller's display path in errors; path requests resolve through the bind
    /// view.
    fn resolve_file_inode_at(
        &self,
        fs_dir: &FsDir,
        path: &str,
        inode_id: Option<i64>,
    ) -> FsResult<InodePtr> {
        match inode_id {
            Some(v) if v > 0 => match fs_dir.store.get_inode(v, None)? {
                Some(view) => Ok(InodePtr::from_owned(view)),
                None => err_ext!(FsError::file_not_found(path).ctx(format!("inode_id={}", v))),
            },
            _ => {
                let inp = self.resolve_path_raw(fs_dir, path)?;
                match inp.task_last() {
                    Some(ptr) => Ok(ptr),
                    None => err_ext!(FsError::file_not_found(path)),
                }
            }
        }
    }

    pub fn resolve_file_inode(
        fs_dir: &FsDir,
        path: &str,
        inode_id: Option<i64>,
    ) -> FsResult<InodePtr> {
        match inode_id {
            Some(v) if v > 0 => match fs_dir.store.get_inode(v, None)? {
                Some(view) => Ok(InodePtr::from_owned(view)),
                None => err_ext!(FsError::file_not_found(path).ctx(format!("inode_id={}", v))),
            },

            _ => {
                // Raw canonical resolution for journal replay (no view aliases).
                let inp = InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store)?;
                match inp.task_last() {
                    Some(ptr) => Ok(ptr),
                    None => err_ext!(FsError::file_not_found(path)),
                }
            }
        }
    }

    /// Allocates the first block of a file that is still empty, so a writer
    /// can skip the AddBlock round trip after CreateFile/OpenFile.
    ///
    /// Best effort: returns `None` when the file already has blocks (another
    /// writer, or a retried create) or no worker can take the block. The
    /// client then falls back to a normal AddBlock, which is the old path.
    ///
    /// The emptiness check and the allocation run under one `fs_dir` write
    /// lock, so two concurrent creates of one path cannot both get a block.
    /// The returned block is registered in `pre_alloc`; only that registration
    /// makes a later `release_block_id` effective.
    pub fn alloc_first_block(
        &self,
        path: &str,
        inode_id: i64,
        client_addr: ClientAddress,
    ) -> Option<LocatedBlock> {
        let res = (|| -> FsResult<Option<LocatedBlock>> {
            let mut fs_dir = self.fs_dir.write();
            let inode = self.resolve_file_inode_at(&fs_dir, path, Some(inode_id))?;
            let file = inode.as_file_ref()?;
            if !file.blocks.is_empty() || file.len != 0 {
                return Ok(None);
            }
            let block =
                self.allocate_block(&mut fs_dir, path, inode, client_addr, vec![], vec![], 0)?;
            let stamps = self.worker_manager.read().schedule_stamps(&block.locs);
            self.register_pre_alloc(
                block.block.id,
                PreAllocBlock {
                    stamps,
                    alloc_ms: LocalTime::mills(),
                },
            );
            Ok(Some(block))
        })();
        match res {
            Ok(v) => v,
            Err(e) => {
                warn!(
                    "alloc_first_block {} (inode {}) skipped: {}",
                    path, inode_id, e
                );
                None
            }
        }
    }

    fn register_pre_alloc(&self, block_id: i64, entry: PreAllocBlock) {
        let mut map = self.pre_alloc.lock();
        if map.len() >= PRE_ALLOC_PRUNE_THRESHOLD {
            let ttl = self.conf.worker_lost_interval_ms();
            let now = LocalTime::mills();
            map.retain(|_, v| now.saturating_sub(v.alloc_ms) < ttl);
        }
        map.insert(block_id, entry);
    }

    /// Drops the release right of pre-allocated blocks that were committed or
    /// handed to another caller.
    fn forget_pre_alloc(&self, block_ids: impl IntoIterator<Item = i64>) {
        let mut ids = block_ids.into_iter().peekable();
        if ids.peek().is_none() {
            return;
        }
        let mut map = self.pre_alloc.lock();
        if map.is_empty() {
            return;
        }
        for id in ids {
            map.remove(&id);
        }
    }

    #[cfg(test)]
    fn has_pre_alloc(&self, block_id: i64) -> bool {
        self.pre_alloc.lock().contains_key(&block_id)
    }

    fn record_deferred_under_replicated(&self, inode_id: i64, ids: Vec<i64>) {
        if ids.is_empty() {
            return;
        }
        let mut map = self.deferred_under_replicated.lock();
        let entry = map.entry(inode_id).or_default();
        for id in ids {
            if !entry.contains(&id) {
                entry.push(id);
            }
        }
    }

    fn take_deferred_under_replicated(&self, inode_id: i64) -> Vec<i64> {
        let mut map = self.deferred_under_replicated.lock();
        if map.is_empty() {
            return Vec::new();
        }
        map.remove(&inode_id).unwrap_or_default()
    }

    fn prune_deferred_under_replicated(&self, block_ids: impl IntoIterator<Item = i64>) {
        let mut map = self.deferred_under_replicated.lock();
        if map.is_empty() {
            return;
        }
        for block_id in block_ids {
            let inode_id = InodeId::get_id(block_id);
            if let Some(ids) = map.get_mut(&inode_id) {
                ids.retain(|id| *id != block_id);
                if ids.is_empty() {
                    map.remove(&inode_id);
                }
            }
        }
    }

    fn remove_worker_blocks(&self, delete_res: &DeleteResult) {
        self.prune_deferred_under_replicated(delete_res.blocks.keys().copied());
        let mut worker_manager = self.worker_manager.write();
        worker_manager.remove_blocks(delete_res);
    }

    #[cfg(test)]
    fn has_deferred_under_replicated(&self, inode_id: i64) -> bool {
        self.deferred_under_replicated
            .lock()
            .contains_key(&inode_id)
    }

    /// Document application to allocate a new block.
    #[allow(clippy::too_many_arguments)]
    pub fn add_block<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        client_addr: ClientAddress,
        commit_blocks: Vec<CommitBlock>,
        exclude_workers: Vec<u32>,
        file_len: i64,
        last_block: Option<ExtendedBlock>,
    ) -> FsResult<LocatedBlock> {
        let path = path.as_ref();
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(path)?;
        let inode = self.resolve_file_inode_at(&fs_dir, path, inode_id)?;
        // Journal the inode's live path: a view alias may be unmounted, and
        // the fs_mode export selects its UFS target from the journaled path.
        let canonical_path = fs_dir.get_inode_path(inode.id())?;
        let file = inode.as_file_ref()?;
        self.forget_pre_alloc(commit_blocks.iter().map(|v| v.block_id));

        // File allows concurrent writes, 'previous' is the previous block,
        // need to check if the next block has already been allocated。
        // If it has been allocated, return that block
        if let Some(next) = file.search_next_block(last_block.map(|v| v.id)) {
            self.invalidate_cache_completion(file);
            // A pending block keeps its assigned workers in `meta.locs`; the
            // location store only knows committed replicas.
            let locs = fs_dir.get_locations(next)?;
            let extend_block = ExtendedBlock {
                id: next.id,
                len: next.len(),
                storage_type: file.storage_policy.storage_type,
                file_type: file.file_type,
                alloc_opts: next.alloc_opts.clone(),
            };
            // The block now has a second writer: its creator may no longer
            // release it.
            self.forget_pre_alloc([next.id]);

            return self.create_locate_block(&canonical_path, extend_block, &locs);
        }

        let inode_id = inode.id();
        let deferred = under_replicated_commit_ids(&commit_blocks, file.replicas);
        let located = self.allocate_block(
            &mut fs_dir,
            &canonical_path,
            inode,
            client_addr,
            commit_blocks,
            exclude_workers,
            file_len,
        )?;
        self.record_deferred_under_replicated(inode_id, deferred);
        Ok(located)
    }

    /// Chooses workers and appends a new block; the caller holds `fs_dir`.
    #[allow(clippy::too_many_arguments)]
    fn allocate_block(
        &self,
        fs_dir: &mut FsDir,
        path: &str,
        inode: InodePtr,
        client_addr: ClientAddress,
        commit_blocks: Vec<CommitBlock>,
        exclude_workers: Vec<u32>,
        file_len: i64,
    ) -> FsResult<LocatedBlock> {
        let file = inode.as_file_ref()?;
        if file.is_complete() {
            self.invalidate_cache_completion(file);
        }
        let block_size = file.block_size as i64;
        let choose_workers = self.choose_worker_for_file(file, client_addr, exclude_workers)?;
        let has_spdk = {
            let wm = self.worker_manager.read();
            wm.workers_have_spdk(&choose_workers)
        };
        let settle_blocks = WorkerManager::settle_snapshot(&commit_blocks);
        let block =
            match fs_dir.acquire_new_block(path, inode, commit_blocks, &choose_workers, file_len) {
                Ok(block) => block,
                Err(e) => {
                    self.worker_manager
                        .write()
                        .unschedule_chosen_workers(&choose_workers, block_size);
                    return Err(e);
                }
            };
        {
            let mut wm = self.worker_manager.write();
            wm.settle_committed_blocks(&settle_blocks);
            wm.bind_scheduled_blocks(&choose_workers, block.id, block_size);
        }
        let located = LocatedBlock {
            block,
            locs: choose_workers,
            has_spdk,
        };

        Ok(located)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn complete_file<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        len: i64,
        commit_blocks: Vec<CommitBlock>,
        client_name: T,
        only_flush: bool,
        set_attr_opts: Option<SetAttrOpts>,
    ) -> FsResult<Option<FileBlocks>> {
        self.complete_file0(
            path,
            inode_id,
            len,
            commit_blocks,
            client_name,
            CompleteFileOptions {
                only_flush,
                return_file_blocks: true,
                set_attr_opts,
                release_block_id: None,
            },
            None,
        )
    }

    /// Flushes file metadata without building the full block-location snapshot.
    pub fn flush_file<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        len: i64,
        commit_blocks: Vec<CommitBlock>,
        client_name: T,
    ) -> FsResult<()> {
        self.complete_file0(
            path,
            inode_id,
            len,
            commit_blocks,
            client_name,
            CompleteFileOptions {
                only_flush: true,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            None,
        )
        .map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn complete_file_with_opts<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        len: i64,
        commit_blocks: Vec<CommitBlock>,
        client_name: T,
        options: CompleteFileOptions,
        replication_handler: Option<&MasterReplicationHandler>,
    ) -> FsResult<Option<FileBlocks>> {
        self.complete_file0(
            path,
            inode_id,
            len,
            commit_blocks,
            client_name,
            options,
            replication_handler,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn complete_file0<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        len: i64,
        commit_blocks: Vec<CommitBlock>,
        client_name: T,
        options: CompleteFileOptions,
        replication_handler: Option<&MasterReplicationHandler>,
    ) -> FsResult<Option<FileBlocks>> {
        let path = path.as_ref();
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(path)?;
        let mut inode = self.resolve_file_inode_at(&fs_dir, path, inode_id)?;
        if self.conf.read_cache_reservation_enabled {
            let mut tracker = self.cache_creation_tracker();
            // Complete/flush can update block metadata even on a closed inode.
            // A second completion must not reuse proof of the first version.
            if tracker.files.get(&inode.id()).is_some_and(|e| e.closed) {
                tracker.files.remove(&inode.id());
            }
        }
        let mut under_replicated =
            under_replicated_commit_ids(&commit_blocks, inode.as_file_ref()?.replicas);
        let settle_blocks = WorkerManager::settle_snapshot(&commit_blocks);
        let committed: Vec<i64> = commit_blocks.iter().map(|v| v.block_id).collect();
        // Only the creator of a still-registered pre-allocation may release
        // it. Checked under `fs_dir`, which also serialises the hand-offs in
        // AddBlock/AssignWorker that remove the registration.
        let release_block_id = options
            .release_block_id
            .filter(|id| self.pre_alloc.lock().contains_key(id));
        let released = fs_dir.complete_file(
            path,
            &mut inode,
            len,
            commit_blocks,
            client_name,
            options.only_flush,
            options.set_attr_opts,
            release_block_id,
        )?;
        let file_completed = !options.only_flush && inode.as_file_ref()?.is_complete();
        if !file_completed {
            self.record_deferred_under_replicated(inode.id(), under_replicated);
            under_replicated = Vec::new();
        } else {
            let mut deferred = self.take_deferred_under_replicated(inode.id());
            if !deferred.is_empty() {
                for id in under_replicated {
                    if !deferred.contains(&id) {
                        deferred.push(id);
                    }
                }
                under_replicated = deferred;
            }
        }
        let cache_completion = if self.conf.read_cache_reservation_enabled
            && !options.only_flush
            && inode.as_file_ref()?.is_complete()
        {
            if let Some(entry) = self.cache_creation_tracker().files.get_mut(&inode.id()) {
                entry.closed = true;
            }
            self.cache_completion(inode.as_file_ref()?)
        } else {
            None
        };
        let released_entry = released.and_then(|b| {
            let entry = self.pre_alloc.lock().remove(&b.id)?;
            Some((b.id, entry))
        });
        self.forget_pre_alloc(committed);

        let res = if options.only_flush && options.return_file_blocks {
            (|| {
                let file = inode.as_file_ref()?;
                let locs = self.get_block_locs(path, &fs_dir, file)?;
                let status = inode.to_file_status(path)?;
                Ok(Some(FileBlocks::new(status, locs)))
            })()
        } else {
            Ok(None)
        };
        drop(fs_dir);

        // Settle the committed blocks, and return an unwritten pre-allocated
        // block's remaining credit, after the namespace lock is gone (same
        // order as delete/free). Settling the released block to zero returns
        // exactly the credit it still owns; credit a heartbeat already
        // reclaimed stays reclaimed.
        {
            let mut wm = self.worker_manager.write();
            wm.settle_committed_blocks(&settle_blocks);
            if let Some((block_id, entry)) = released_entry {
                let releases: Vec<_> = entry
                    .stamps
                    .iter()
                    .map(|&(worker_id, _)| (block_id, 0, worker_id))
                    .collect();
                wm.settle_committed_blocks(&releases);
            }
        }

        if let Some(completion) = cache_completion {
            // Best-effort proof must not turn a completed write into an RPC error.
            if let Err(error) = self.publish_cache_completion(completion) {
                warn!("skip read-cache reservation confirmation: {error}");
            }
        }
        report_under_replicated_commits(replication_handler, under_replicated);
        res
    }

    pub fn get_file_blocks(
        &self,
        path: &str,
        fs_dir: &FsDir,
        inp: &InodePath,
    ) -> FsResult<FileBlocks> {
        let inode = try_option!(inp.get_last_inode(), "File {} not exists", path);
        let file = inode.as_file_ref()?;
        let blocks = self.get_block_locs(path, fs_dir, file)?;
        Ok(FileBlocks::new(inode.to_file_status(path)?, blocks))
    }

    fn get_block_locs(
        &self,
        path: &str,
        fs_dir: &FsDir,
        file: &InodeFile,
    ) -> FsResult<Vec<LocatedBlock>> {
        let file_locs = fs_dir.get_file_locations(file)?;
        // Location reads only need the caller's namespace guard. Acquire worker
        // state afterwards so RocksDB lookups do not delay heartbeats.
        let wm = self.worker_manager.read();
        Self::get_block_locs_from_locations(path, file, &file_locs, &wm)
    }

    fn get_block_locs_from_locations(
        path: &str,
        file: &InodeFile,
        file_locs: &HashMap<i64, Vec<BlockLocation>>,
        wm: &WorkerManager,
    ) -> FsResult<Vec<LocatedBlock>> {
        let mut block_locs = Vec::with_capacity(file_locs.len());

        for (index, meta) in file.blocks.iter().enumerate() {
            if index + 1 < file.blocks.len() && meta.len() != file.block_size as i64 {
                return err_box!(
                    "block status abnormal, block id {}, block len {}, expected block size {}",
                    meta.id,
                    meta.len(),
                    file.block_size
                );
            }

            let extend_block = ExtendedBlock {
                id: meta.id,
                len: meta.len(),
                storage_type: file.storage_policy.storage_type,
                file_type: file.file_type,
                alloc_opts: meta.alloc_opts.clone(),
            };

            let lc = try_option!(
                file_locs.get(&meta.id),
                "File {}, block {} Lost (no worker can read)",
                path,
                meta.id
            );
            let lb = wm.create_locate_block(path, extend_block, lc)?;
            block_locs.push(lb);
        }

        Ok(block_locs)
    }

    pub fn get_block_locations<T: AsRef<str>>(&self, path: T) -> FsResult<FileBlocks> {
        self.get_block_locations_by_id(path, None)
    }

    /// Block locations for reads, optionally pinned to the inode a file handle
    /// names.
    ///
    /// Export reads resolve the handle to a path first, and a rename or a
    /// create at the same name can land between that resolution and this call.
    /// Passing `inode_id` makes the master hand back the blocks of *that* inode
    /// (or fail when it is gone) instead of whatever currently occupies the
    /// path.
    pub fn get_block_locations_by_id<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
    ) -> FsResult<FileBlocks> {
        let fs_dir = self.fs_dir.read();
        let path = path.as_ref();
        // `InodePath` owns the inodes it loaded from the store and `InodePtr` is
        // a raw pointer into that owner, so the binding must outlive `inode`.
        let path_inodes;
        let inode = match inode_id {
            Some(id) => {
                if id <= 0 {
                    return err_ext!(FsError::file_expired(path));
                }
                self.master_monitor.check_serving()?;
                match fs_dir.resolve_live_inode_path(id, MAX_EXPORT_CHAIN_DEPTH) {
                    Ok(canonical) => Self::check_not_staging_path(&canonical)?,
                    Err(err @ FsError::Expired(_)) => {
                        // A surviving hard link can still name this inode even
                        // when its recorded canonical edge has been unlinked.
                        let alias = self.resolve_path(&fs_dir, path)?;
                        if alias.get_last_inode().is_none_or(|inode| inode.id() != id) {
                            return Err(err);
                        }
                    }
                    Err(err) => return Err(err),
                }
                self.resolve_file_inode_at(&fs_dir, path, Some(id))?
            }
            None => {
                path_inodes = self.resolve_path(&fs_dir, path)?;
                match path_inodes.get_last_inode() {
                    Some(v) => v,
                    None => return err_ext!(FsError::file_not_found(path)),
                }
            }
        };
        let file = inode.as_file_ref()?;
        let block_locs = self.get_block_locs(path, &fs_dir, file)?;
        let locate_blocks = FileBlocks {
            status: inode.to_file_status(path)?,
            block_locs,
        };

        Ok(locate_blocks)
    }

    pub fn get_file_block_details<T: AsRef<str>>(&self, path: T) -> FsResult<FileBlockDetails> {
        let path = path.as_ref();

        let (status, block_snapshots, worker_snapshots) = {
            let fs_dir = self.fs_dir.read();
            let inp = self.resolve_path(&fs_dir, path)?;
            let inode = match inp.get_last_inode() {
                Some(inode) => inode,
                None => return err_ext!(FsError::file_not_found(path)),
            };
            let file = inode.as_file_ref()?;
            let file_locs = fs_dir.get_file_locations(file)?;
            let status = inode.to_file_status(path)?;
            let mut offset = 0;
            let mut block_snapshots = Vec::with_capacity(file.blocks.len());
            let mut worker_ids = HashSet::new();

            for meta in &file.blocks {
                let len = meta.len();
                let replicas = file_locs.get(&meta.id).cloned().unwrap_or_default();
                for replica in &replicas {
                    worker_ids.insert(replica.worker_id);
                }
                block_snapshots.push((meta.id, len, offset, replicas));
                offset += len;
            }

            // Snapshot worker state under the existing fs_dir -> worker_manager lock order.
            let worker_snapshots = {
                let worker_manager = self.worker_manager.read();
                worker_ids
                    .into_iter()
                    .map(|worker_id| {
                        let (address, state) = if let Some(worker) =
                            worker_manager.get_worker(worker_id)
                        {
                            (Some(worker.address.clone()), worker.status)
                        } else if let Some(worker) = worker_manager.get_known_worker(worker_id) {
                            (Some(worker.address.clone()), WorkerStatus::Lost)
                        } else {
                            (None, WorkerStatus::Unknown)
                        };
                        (worker_id, (address, state))
                    })
                    .collect::<HashMap<_, _>>()
            };

            (status, block_snapshots, worker_snapshots)
        };

        let blocks = block_snapshots
            .into_iter()
            .map(|(block_id, len, offset, locations)| {
                let mut replicas = locations
                    .into_iter()
                    .map(|location| BlockReplicaDetail {
                        worker_id: location.worker_id,
                        storage_type: location.storage_type,
                        address: worker_snapshots
                            .get(&location.worker_id)
                            .and_then(|(address, _)| address.clone()),
                        state: worker_snapshots
                            .get(&location.worker_id)
                            .map(|(_, state)| *state)
                            .unwrap_or(WorkerStatus::Unknown),
                    })
                    .collect::<Vec<_>>();
                replicas.sort_by_key(|replica| replica.worker_id);

                FileBlockDetail {
                    block_id,
                    len,
                    offset,
                    replicas,
                }
            })
            .collect();

        Ok(FileBlockDetails { status, blocks })
    }

    pub fn cv_metadata_snapshot_page(
        &self,
        page_token: Option<String>,
        page_size: usize,
    ) -> FsResult<CvMetadataSnapshotPage> {
        if page_size == 0 {
            return err_box!("cv metadata snapshot page_size must be greater than 0");
        }

        let fs_dir = self.fs_dir.read();
        let epoch = fs_dir.op_id.get();
        let start_after = page_token.filter(|token| !token.is_empty());
        let mut entries = Vec::with_capacity(page_size.saturating_add(1));
        self.collect_cv_metadata_snapshot_page(
            &fs_dir,
            fs_dir.root_dir(),
            "/",
            start_after.as_deref(),
            page_size.saturating_add(1),
            &mut entries,
        )?;

        let next_page_token = if entries.len() > page_size {
            let token = entries
                .get(page_size.saturating_sub(1))
                .map(|entry| entry.status.path.clone());
            entries.truncate(page_size);
            token
        } else {
            None
        };

        Ok(CvMetadataSnapshotPage {
            entries,
            next_page_token,
            epoch,
        })
    }

    fn collect_cv_metadata_snapshot_page(
        &self,
        fs_dir: &FsDir,
        inode: &InodeView,
        path: &str,
        start_after: Option<&str>,
        limit: usize,
        entries: &mut Vec<CvMetadataSnapshotEntry>,
    ) -> FsResult<()> {
        if entries.len() >= limit {
            return Ok(());
        }
        if let Some(token) = start_after {
            if path != "/" && token > path && !snapshot_token_in_subtree(token, path) {
                return Ok(());
            }
        }

        let resolved = self.resolve_snapshot_inode(fs_dir, inode)?;
        if start_after.map(|token| path > token).unwrap_or(true) {
            let status = resolved.to_file_status(path)?;
            let blocks = if let Ok(file) = resolved.as_file_ref() {
                Some(FileBlocks::new(
                    status.clone(),
                    self.get_block_locs(path, fs_dir, file)?,
                ))
            } else {
                None
            };
            entries.push(CvMetadataSnapshotEntry { status, blocks });
            if entries.len() >= limit {
                return Ok(());
            }
        }

        if let InodeView::Dir(dir) = resolved.as_ref() {
            for child in dir.children_iter() {
                let child_path = child_snapshot_path(path, child.name());
                self.collect_cv_metadata_snapshot_page(
                    fs_dir,
                    child,
                    &child_path,
                    start_after,
                    limit,
                    entries,
                )?;
                if entries.len() >= limit {
                    return Ok(());
                }
            }
        }

        Ok(())
    }

    /// Directory children live only in the in-memory tree. Borrow that node.
    /// `FileEntry` stores a name and id, so load the file inode for its blocks
    /// and hard-link name. The caller holds the namespace read lock for the walk.
    fn resolve_snapshot_inode<'a>(
        &self,
        fs_dir: &FsDir,
        inode: &'a InodeView,
    ) -> FsResult<Cow<'a, InodeView>> {
        if let InodeView::FileEntry(entry) = inode {
            let loaded = fs_dir
                .store
                .get_inode(entry.id, Some(&entry.name))?
                .ok_or_else(|| FsError::file_not_found(entry.name.clone()))?;
            return Ok(Cow::Owned(loaded));
        }
        Ok(Cow::Borrowed(inode))
    }

    pub fn filesystem_info(&self) -> FsResult<FilesystemInfo> {
        let metrics = Master::get_metrics()?;
        let mut info = FilesystemInfo {
            inode_dir_num: metrics.inode_dir_num.get(),
            inode_file_num: metrics.inode_file_num.get(),
            ..Default::default()
        };

        let wm = self.worker_manager.read();

        // Requests can only reach active master
        info.active_master = wm.conf.master_addr().to_string();
        for peer in &wm.conf.journal.journal_addrs {
            info.journal_nodes.push(peer.to_string())
        }

        for (_, worker) in wm.worker_map.workers() {
            info.capacity += worker.capacity;
            info.available += worker.available;
            info.fs_used += worker.fs_used;
            info.non_fs_used += worker.non_fs_used;
            info.reserved_bytes += worker.reserved_bytes;
            info.block_num += worker.block_num;

            match worker.status {
                WorkerStatus::Live => {
                    info.live_workers.push(worker.clone());
                    // Only Live workers are eligible for new allocations, so the
                    // allocatable view mirrors the allocation policy. Failed
                    // storage dirs are already excluded from worker.capacity.
                    info.allocatable_capacity += worker.capacity;
                    info.allocatable_available += worker.allocatable_available().max(0);
                }
                WorkerStatus::Blacklist => info.blacklist_workers.push(worker.clone()),
                WorkerStatus::Decommission => info.decommission_workers.push(worker.clone()),
                _ => (),
            }
        }

        for (_, worker) in wm.worker_map.lost_workers() {
            info.lost_workers.push(worker.clone());
        }

        Ok(info)
    }

    pub fn fs_dir(&self) -> ArcRwLock<FsDir> {
        self.fs_dir.clone()
    }

    pub fn create_leader_snapshot(&self, force: bool) -> FsResult<LeaderSnapshotInfo> {
        let fs_dir = self.fs_dir.read();
        fs_dir.create_snapshot(force)
    }

    // Add a test worker and unit tests will use it.
    pub fn add_test_worker(&self, worker: WorkerInfo) {
        let mut wm = self.worker_manager.write();
        wm.add_test_worker(worker);
    }

    pub fn sum_hash(&self) -> CommonResult<u128> {
        let fs_dir = self.fs_dir.read();
        fs_dir.sum_hash()
    }

    pub fn last_inode_id(&self) -> i64 {
        let fs_dir = self.fs_dir.read();
        fs_dir.last_inode_id()
    }

    pub fn get_file_counts(&self) -> (i64, i64) {
        let fs_dir = self.fs_dir.read();
        fs_dir.get_file_counts()
    }

    // Create a directory number based on rocksdb data for testing.
    pub fn create_tree(&self) -> CommonResult<InodeView> {
        let fs_dir = self.fs_dir.read();
        fs_dir.create_tree()
    }

    // Restore in-memory tree from RocksDB (for testing without Raft).
    // In production, Raft automatically restores via apply_snapshot().
    pub fn restore_from_rocksdb(&self) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        fs_dir.restore_from_rocksdb()
    }

    fn block_inode_state(&self, id: i64) -> FsResult<BlockInodeState> {
        let fs_dir = self.fs_dir.read();
        fs_dir.block_inode_state(id)
    }

    fn follower_worker_state_enabled(&self) -> bool {
        self.conf.follower_worker_state_enabled || self.conf.follower_reads_enabled
    }

    /// Evaluate the configured follower-read freshness policy against one
    /// immutable Raft/journal observation.
    pub fn follower_read_refusal(
        &self,
        snapshot: &FollowerReadinessSnapshot,
    ) -> Option<FollowerReadRefusal> {
        snapshot.refusal_reason(
            Duration::from_millis(self.follower_read_contact_timeout_ms),
            self.conf.follower_read_max_commit_lag,
            Duration::from_millis(self.conf.follower_read_apply_stall_timeout_ms()),
        )
    }

    /// Caller holds the write side of `follower_block_report_lock`.
    fn reset_passive_view_for_current_epoch(&self) {
        let snapshot = self.master_monitor.follower_readiness_snapshot();
        if snapshot.role != curvine_raft::raft::RoleState::Follower {
            return;
        }
        for worker_id in self
            .follower_block_report_state
            .reset_for_epoch(snapshot.term, snapshot.leadership_epoch)
        {
            self.follower_full_report_tracker.reset(worker_id);
        }
    }

    /// Record the registration state needed by follower block-location reads.
    /// This state is local and is reset whenever the worker starts a new session.
    #[cfg(test)]
    fn observe_passive_worker_heartbeat(&self, status: HeartbeatStatus, worker_id: u32) {
        let _serial = self.follower_block_report_lock.write();
        if self.master_monitor.is_active()
            || self.master_monitor.follower_readiness_snapshot().role
                != curvine_raft::raft::RoleState::Follower
        {
            return;
        }
        self.reset_passive_view_for_current_epoch();
        let worker_manager = self.worker_manager.read();
        self.observe_passive_worker_heartbeat_locked(status, worker_id, &worker_manager);
    }

    fn observe_passive_worker_heartbeat_locked(
        &self,
        status: HeartbeatStatus,
        worker_id: u32,
        worker_manager: &WorkerManager,
    ) {
        let mut retained_workers: HashSet<u32> = worker_manager
            .get_last_heartbeat()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        if status == HeartbeatStatus::Start {
            // A provisional Start may not yet be visible in WorkerManager,
            // but its new session still needs a full report.
            retained_workers.insert(worker_id);
        }
        for stale_worker in self
            .follower_block_report_state
            .retain_workers(&retained_workers)
        {
            self.follower_full_report_tracker.reset(stale_worker);
        }
        match status {
            HeartbeatStatus::Start => {
                self.follower_full_report_tracker.reset(worker_id);
                self.follower_block_report_state
                    .observe_worker(worker_id, true);
            }
            HeartbeatStatus::Running => {
                self.follower_block_report_state
                    .observe_worker(worker_id, false);
            }
            HeartbeatStatus::End => {
                self.follower_full_report_tracker.reset(worker_id);
                self.follower_block_report_state.forget_worker(worker_id);
            }
        }
    }

    /// Apply a passive worker heartbeat while holding the follower report lock
    /// across registration validation, readiness invalidation, and the worker
    /// map update. Reports and location reads take the same lock before the
    /// worker map, so an old session cannot restore readiness between a Start
    /// reset and installation of the new session.
    pub(crate) fn process_passive_worker_heartbeat<V, U>(
        &self,
        status: HeartbeatStatus,
        worker_id: u32,
        validate: V,
        update: U,
    ) -> FsResult<()>
    where
        V: FnOnce(&WorkerManager) -> FsResult<()>,
        U: FnOnce(&mut WorkerManager) -> FsResult<()>,
    {
        let _serial = self.follower_block_report_lock.write();
        let initial_snapshot = self.master_monitor.follower_readiness_snapshot();
        if self.master_monitor.is_active() || initial_snapshot.role != RoleState::Follower {
            return err_box!("Passive worker heartbeats are not accepted by the active master");
        }
        self.reset_passive_view_for_current_epoch();

        let mut worker_manager = self.worker_manager.write();
        let current_snapshot = self.master_monitor.follower_readiness_snapshot();
        if self.master_monitor.is_active()
            || current_snapshot.role != RoleState::Follower
            || current_snapshot.leadership_epoch != initial_snapshot.leadership_epoch
        {
            return err_box!("Passive worker heartbeat crossed a leadership epoch");
        }
        validate(&worker_manager)?;
        if status == HeartbeatStatus::Start {
            // Revoke readiness after validation but before publishing the new
            // worker session. The report lock keeps reports from observing the
            // old map between these operations.
            self.observe_passive_worker_heartbeat_locked(status, worker_id, &worker_manager);
        }
        update(&mut worker_manager)?;
        let current_snapshot = self.master_monitor.follower_readiness_snapshot();
        if self.master_monitor.is_active()
            || current_snapshot.role != RoleState::Follower
            || current_snapshot.leadership_epoch != initial_snapshot.leadership_epoch
        {
            return err_box!("Passive worker heartbeat crossed a leadership epoch");
        }
        if status != HeartbeatStatus::Start {
            self.observe_passive_worker_heartbeat_locked(status, worker_id, &worker_manager);
        }
        drop(worker_manager);

        if status == HeartbeatStatus::Running
            && self
                .follower_block_report_state
                .requires_full_report(worker_id)
            && !self
                .follower_block_report_state
                .reconcile_pending(worker_id)
            && !self
                .follower_full_report_tracker
                .has_open_session(worker_id, LocalTime::mills())
        {
            return Err(FsError::in_progress_msg(format!(
                "ResyncRequired: worker {} must send a full report to refresh follower state",
                worker_id
            )));
        }

        Ok(())
    }

    /// Forget a worker's passive state after local heartbeat expiry. No block
    /// rows are removed here; only the active leader may run lost-worker cleanup.
    pub fn forget_passive_worker(&self, worker_id: u32) {
        let _serial = self.follower_block_report_lock.write();
        if self.master_monitor.is_active()
            || self.master_monitor.follower_readiness_snapshot().role
                != curvine_raft::raft::RoleState::Follower
        {
            return;
        }
        self.reset_passive_view_for_current_epoch();
        self.follower_full_report_tracker.reset(worker_id);
        self.follower_block_report_state.forget_worker(worker_id);
    }

    fn follower_file_locations_ready(
        &self,
        file: &InodeFile,
        file_locations: &HashMap<i64, Vec<BlockLocation>>,
        worker_manager: &WorkerManager,
    ) -> Option<HashMap<i64, Vec<BlockLocation>>> {
        if file.blocks.is_empty() {
            // Empty files and UFS-only files legitimately have no Curvine
            // block locations. A nonempty Curvine-backed file does not.
            return (file.len == 0 || file.storage_policy.ufs_only()).then(HashMap::new);
        }

        let now_ms = LocalTime::mills();
        let max_worker_age_ms = self.conf.worker_blacklist_interval_ms();
        self.follower_block_report_state
            .with_readiness(|readiness| {
                let mut safe_locations = HashMap::with_capacity(file.blocks.len());
                for block in &file.blocks {
                    if readiness.has_deferred_block(block.id) {
                        return None;
                    }
                    let locations = file_locations.get(&block.id)?;
                    let usable = locations
                        .iter()
                        .filter(|location| {
                            readiness.worker_ready(location.worker_id)
                                && worker_manager.get_worker(location.worker_id).is_some_and(
                                    |worker| {
                                        worker.is_live()
                                            && now_ms.saturating_sub(worker.last_update)
                                                <= max_worker_age_ms
                                    },
                                )
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    if usable.is_empty() {
                        return None;
                    }
                    safe_locations.insert(block.id, usable);
                }
                Some(safe_locations)
            })
    }

    /// Return a block-location snapshot only when both the Raft/journal state
    /// and at least one current, report-ready replica per block are available.
    /// The follower report read lock, namespace guard, and worker-state guard
    /// remain held through construction and the final epoch check. A report
    /// writer makes this method fail fast with `None`, allowing RPC fallback
    /// instead of queueing behind a potentially long report scan.
    pub fn follower_get_block_locations_if_ready<T: AsRef<str>>(
        &self,
        path: T,
    ) -> FsResult<Option<FileBlocks>> {
        if !self.follower_worker_state_enabled() {
            return Ok(None);
        }

        let Some(mut _serial) = self.follower_block_report_lock.try_read() else {
            return Ok(None);
        };
        let initial_snapshot = self.master_monitor.follower_readiness_snapshot();
        if initial_snapshot.role != RoleState::Follower
            || self.follower_read_refusal(&initial_snapshot).is_some()
        {
            return Ok(None);
        }
        if !self
            .follower_block_report_state
            .has_epoch(initial_snapshot.term, initial_snapshot.leadership_epoch)
        {
            drop(_serial);
            let Some(_reset_guard) = self.follower_block_report_lock.try_write() else {
                return Ok(None);
            };
            let reset_snapshot = self.master_monitor.follower_readiness_snapshot();
            if self.master_monitor.is_active()
                || reset_snapshot.role != RoleState::Follower
                || reset_snapshot.leadership_epoch != initial_snapshot.leadership_epoch
                || self.follower_read_refusal(&reset_snapshot).is_some()
            {
                return Ok(None);
            }
            self.reset_passive_view_for_current_epoch();
            drop(_reset_guard);
            let Some(read_guard) = self.follower_block_report_lock.try_read() else {
                return Ok(None);
            };
            _serial = read_guard;
            let reset_complete_snapshot = self.master_monitor.follower_readiness_snapshot();
            if self.master_monitor.is_active()
                || reset_complete_snapshot.role != RoleState::Follower
                || reset_complete_snapshot.leadership_epoch != initial_snapshot.leadership_epoch
                || self
                    .follower_read_refusal(&reset_complete_snapshot)
                    .is_some()
                || !self.follower_block_report_state.has_epoch(
                    reset_complete_snapshot.term,
                    reset_complete_snapshot.leadership_epoch,
                )
            {
                return Ok(None);
            }
        }

        let fs_dir = self.fs_dir.read();
        let worker_manager = self.worker_manager.read();
        let path = path.as_ref();
        let result: FsResult<Option<FileBlocks>> = (|| {
            let inp = self.resolve_path(&fs_dir, path)?;
            let Some(inode) = inp.get_last_inode() else {
                return Err(FsError::file_not_found(path));
            };
            let file = inode.as_file_ref()?;
            let file_locations = fs_dir.get_file_locations(file)?;
            let Some(safe_file_locations) =
                self.follower_file_locations_ready(file, &file_locations, &worker_manager)
            else {
                return Ok(None);
            };
            let block_locs = Self::get_block_locs_from_locations(
                path,
                file,
                &safe_file_locations,
                &worker_manager,
            )?;
            Ok(Some(FileBlocks {
                status: inode.to_file_status(path)?,
                block_locs,
            }))
        })();

        let final_snapshot = self.master_monitor.follower_readiness_snapshot();
        if self.master_monitor.is_active()
            || initial_snapshot.leadership_epoch != final_snapshot.leadership_epoch
            || final_snapshot.role != RoleState::Follower
            || self.follower_read_refusal(&final_snapshot).is_some()
        {
            return Ok(None);
        }

        result
    }

    pub fn reset_full_block_report(&self, worker_id: u32) {
        self.full_report_tracker.reset(worker_id);
        self.invalidate_full_block_reconcile(worker_id);
    }

    /// Report id of the last fully processed full report of the worker.
    #[doc(hidden)]
    pub fn full_report_completed_round(&self, worker_id: u32) -> Option<u64> {
        self.full_report_tracker.completed_round(worker_id)
    }

    /// Number of workers with a partially accumulated full report.
    #[doc(hidden)]
    pub fn full_report_open_sessions(&self) -> usize {
        self.full_report_tracker.open_sessions()
    }

    fn invalidate_full_block_report_session(&self, worker_id: u32) {
        self.full_report_tracker
            .invalidate_session(worker_id, LocalTime::mills());
    }

    fn invalidate_full_block_state(&self, worker_id: u32) {
        self.invalidate_full_block_report_session(worker_id);
        self.invalidate_full_block_reconcile(worker_id);
    }

    fn invalidate_full_block_reconcile(&self, worker_id: u32) {
        let mut reconciles = self.full_block_reconciles.lock();
        if let Some(state) = reconciles.get_mut(&worker_id) {
            state.generation = state.generation.saturating_add(1);
            state.pending = None;
            if !state.running {
                reconciles.remove(&worker_id);
            }
        }
    }

    /// Process block reports
    pub fn block_report(
        &self,
        list: BlockReportList,
        replication_handler: Option<MasterReplicationHandler>,
    ) -> FsResult<BlockReportResult> {
        // A report from another cluster must be rejected before any of it is
        // applied, the allocator floor included: heartbeats already refuse such a
        // worker, and a foreign payload must not be able to move this cluster's
        // metadata.
        self.worker_manager
            .read()
            .check_cluster_id(&list.cluster_id)?;
        self.raise_inode_id_floor(&list.blocks);

        // Quarantined too: a stale snapshot would re-add the location or prune the new marker.
        let invalidate_full_reconcile = !list.full_report
            && list.blocks.iter().any(|block| {
                matches!(
                    block.status,
                    BlockReportStatus::Finalized
                        | BlockReportStatus::Writing
                        | BlockReportStatus::Quarantined
                )
            });
        if invalidate_full_reconcile {
            self.invalidate_full_block_state(list.worker_id);
        }

        let full_reported_blocks = match self.full_report_tracker.collect(&list, LocalTime::mills())
        {
            FullReportProgress::Duplicate => {
                // The response to this batch may have been lost, so its delete
                // commands and location updates must still be delivered. Both are
                // idempotent; only the session and the reconcile are skipped.
                info!(
                    "resent batch of completed full block report {} from worker {}: not reconciling again",
                    list.report_id, list.worker_id
                );
                None
            }
            FullReportProgress::InFlight => {
                // The first attempt may still fail, so do not acknowledge the resend.
                // The worker retries IO errors after a short backoff.
                return Err(FsError::io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "full block report {} from worker {} is still being processed",
                        list.report_id, list.worker_id
                    ),
                )));
            }
            FullReportProgress::Complete(inventory) => Some(inventory.into_blocks()),
            FullReportProgress::Partial => None,
            FullReportProgress::CapacityExceeded => {
                return Err(FsError::io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "full block report inventory limit reached for worker {}",
                        list.worker_id
                    ),
                )))
            }
            FullReportProgress::Restart => {
                // The earlier batches reached another master (leader change) or
                // were lost with a master restart, so this batch cannot complete
                // the report here. Ask for the round again instead of keeping an
                // accumulator that never reaches total_len.
                warn!(
                    "full block report {} from worker {} is missing its earlier batches: asking the worker to restart the round",
                    list.report_id, list.worker_id
                );
                return Ok(BlockReportResult {
                    restart_full_report: true,
                    ..Default::default()
                });
            }
        };
        if list.blocks.is_empty() && full_reported_blocks.is_none() {
            return Ok(BlockReportResult::default());
        }

        //(Whether to increase, block id, block location)
        let mut checked = Vec::with_capacity(list.blocks.len());
        let mut delete_blocks = Vec::new();
        let mut missing_blocks = 0usize;
        let mut not_file_blocks = 0usize;
        for item in list.blocks {
            match item.status {
                // Quarantined goes through the inode check too: a quarantined
                // replica of a deleted file is told to delete, not repaired.
                BlockReportStatus::Finalized
                | BlockReportStatus::Writing
                | BlockReportStatus::Quarantined => {
                    // Only Writing defers (the writer may still commit). A
                    // Quarantined replica is unreadable and the worker parks
                    // its delete until the extent is released.
                    let defer_writing_delete =
                        item.status == BlockReportStatus::Writing && !list.full_report;
                    let state = match self.block_inode_state(item.id) {
                        Ok(v) => v,
                        // Store failure only (RocksDB read/decode); payload cannot cause it.
                        // Pre-existing: item skipped, report acks, worker never resends, so a
                        // Quarantined item stays a location until the next full report.
                        // Fix shape: abort the session + return Err, as passive_block_report does.
                        Err(e) => {
                            warn!("block_report {item:?}: {e}");
                            continue;
                        }
                    };
                    match state {
                        BlockInodeState::File => checked.push((item, Some(BlockInodeState::File))),
                        BlockInodeState::Missing if defer_writing_delete => {
                            warn!(
                                "block_report deferred deletion for writing block {} on worker {} because its inode is missing",
                                item.id, list.worker_id
                            );
                        }
                        BlockInodeState::NotFile if defer_writing_delete => {
                            warn!(
                                "block_report deferred deletion for writing block {} on worker {} because its inode is not a file",
                                item.id, list.worker_id
                            );
                        }
                        BlockInodeState::Missing => {
                            missing_blocks += 1;
                            delete_blocks.push(item.id);
                            checked.push((item, Some(BlockInodeState::Missing)));
                        }
                        BlockInodeState::NotFile => {
                            not_file_blocks += 1;
                            delete_blocks.push(item.id);
                            checked.push((item, Some(BlockInodeState::NotFile)));
                        }
                    }
                }
                BlockReportStatus::Deleted => checked.push((item, None)),
            }
        }
        if missing_blocks > 0 || not_file_blocks > 0 {
            warn!(
                "block_report found {} missing-inode and {} non-file-inode blocks for worker {}; scheduling worker deletion",
                missing_blocks, not_file_blocks, list.worker_id
            );
        }

        #[cfg(test)]
        {
            // Bind first: an `if let` on the guard would hold it while parked.
            let gate = self.block_report_apply_gate.lock().take();
            if let Some(gate) = gate {
                let _ = gate.recv_timeout(Duration::from_secs(5));
            }
        }

        let mut batch: Vec<(bool, i64, BlockLocation)> = vec![];
        let mut corrupt_blocks = Vec::new();
        let mut quarantined_blocks = Vec::new();
        // Quarantined items re-check the inode under a read guard held across
        // the marker set (lock order fs_dir -> worker_manager, as elsewhere).
        // A delete runs fs_dir.write() then remove_blocks under wm; without
        // the guard it can complete between the check above and the marker
        // set, leaving a marker for a dead block and dropping the delete it
        // queued. Held only when the report carries a Quarantined item.
        // TODO: held across the whole batch once taken, up to block_report_limit
        // (100k) items with one inode read per Quarantined item; process the
        // Quarantined items in BLOCK_REPORT_WRITE_CHUNK chunks instead.
        let has_quarantined = checked
            .iter()
            .any(|(item, _)| item.status == BlockReportStatus::Quarantined);
        let fs_dir_guard = has_quarantined.then(|| self.fs_dir.read());
        let mut wm = self.worker_manager.write();
        for (item, exists) in checked {
            let loc = BlockLocation::new(list.worker_id, item.storage_type);
            match item.status {
                BlockReportStatus::Finalized => {
                    let state = match exists {
                        Some(v) => v,
                        None => {
                            warn!(
                                "block_report invariant violated: missing inode state for block {}",
                                item.id
                            );
                            continue;
                        }
                    };

                    // A live replica report supersedes any earlier quarantine.
                    wm.release_quarantine(list.worker_id, item.id);
                    match state {
                        BlockInodeState::File => batch.push((true, item.id, loc)),
                        BlockInodeState::Missing | BlockInodeState::NotFile => {
                            batch.push((false, item.id, loc));
                            wm.remove_block(list.worker_id, item.id);
                        }
                    }
                }
                // An unfinalized Writing replica must not be registered as a
                // readable block location: a replica evicted mid-write on a
                // degraded pipeline stays in Writing on its worker, and a later
                // full block report would otherwise re-advertise that partial
                // replica alongside committed survivors.
                BlockReportStatus::Writing => {
                    let state = match exists {
                        Some(v) => v,
                        None => {
                            warn!(
                                "block_report invariant violated: missing inode state for block {}",
                                item.id
                            );
                            continue;
                        }
                    };

                    match state {
                        BlockInodeState::File => {}
                        BlockInodeState::Missing | BlockInodeState::NotFile => {
                            batch.push((false, item.id, loc));
                            wm.remove_block(list.worker_id, item.id);
                        }
                    }
                }
                BlockReportStatus::Deleted => {
                    if item.corrupted {
                        corrupt_blocks.push(item.id);
                    }
                    batch.push((false, item.id, loc));
                    wm.deleted_block(list.worker_id, item.id);
                    wm.release_quarantine(list.worker_id, item.id);
                }
                BlockReportStatus::Quarantined => {
                    let state = match exists {
                        Some(v) => v,
                        None => {
                            warn!(
                                "block_report invariant violated: missing inode state for block {}",
                                item.id
                            );
                            continue;
                        }
                    };
                    batch.push((false, item.id, loc));
                    let was_file = matches!(state, BlockInodeState::File);
                    let recheck = match (state, fs_dir_guard.as_ref()) {
                        (BlockInodeState::File, Some(fs_dir)) => {
                            match fs_dir.block_inode_state(item.id) {
                                Ok(v) => v,
                                Err(e) => {
                                    // Not reachable in-tree: only a RocksDB read/decode fault on the
                                    // master fails this lookup; no report payload can (an unknown id
                                    // is Ok(Missing)), and the classify loop already resolved this id.
                                    warn!("block_report {item:?}: {e}");
                                    continue;
                                }
                            }
                        }
                        (state, _) => state,
                    };
                    match recheck {
                        // Not a location; repair once per marker.
                        BlockInodeState::File => {
                            if wm.quarantine_block(list.worker_id, item.id) {
                                quarantined_blocks.push(item.id);
                            }
                        }
                        // File gone: no marker, no repair; delete is parked by the worker.
                        BlockInodeState::Missing | BlockInodeState::NotFile => {
                            wm.release_quarantine(list.worker_id, item.id);
                            wm.remove_block(list.worker_id, item.id);
                            // The classify loop above already queued the delete unless
                            // the inode died between its check and this re-check.
                            if was_file {
                                delete_blocks.push(item.id);
                            }
                        }
                    }
                }
            }
        }
        drop(wm);
        drop(fs_dir_guard);

        // Keep the block ids of a completing batch so a failure can be retried.
        let retry_blocks = full_reported_blocks.clone();
        let corrupt_handler = if corrupt_blocks.is_empty() && quarantined_blocks.is_empty() {
            None
        } else {
            replication_handler.clone()
        };
        let applied = (|| -> FsResult<()> {
            if let Some(reported_blocks) = full_reported_blocks {
                self.submit_full_block_reconcile(
                    list.worker_id,
                    reported_blocks,
                    replication_handler,
                )?;
            }
            self.apply_block_report_batch(batch)
        })();

        if let Some(blocks) = retry_blocks {
            let now = LocalTime::mills();
            match &applied {
                Ok(()) => self
                    .full_report_tracker
                    .finish(list.worker_id, list.report_id, now),
                Err(_) => self.full_report_tracker.abort(
                    list.worker_id,
                    list.report_id,
                    list.total_len,
                    list.batch_index,
                    FullReportInventory::without_slot(blocks),
                    now,
                ),
            }
        }
        applied?;

        if !corrupt_blocks.is_empty() {
            self.recover_unusable_replicas(
                list.worker_id,
                &corrupt_blocks,
                "removed as corrupt",
                corrupt_handler.clone(),
            );
        }
        if !quarantined_blocks.is_empty() {
            self.recover_unusable_replicas(
                list.worker_id,
                &quarantined_blocks,
                "quarantined",
                corrupt_handler,
            );
        }

        Ok(BlockReportResult {
            delete_blocks,
            corrupt_blocks,
            #[cfg(test)]
            quarantined_blocks,
            restart_full_report: false,
        })
    }

    /// Unusable replicas: invalidate unreadable cache files, re-replicate the rest.
    fn recover_unusable_replicas(
        &self,
        worker_id: u32,
        block_ids: &[i64],
        reason: &str,
        replication_handler: Option<MasterReplicationHandler>,
    ) {
        warn!(
            "worker {} has {} block replicas {}: {:?}",
            worker_id,
            block_ids.len(),
            reason,
            block_ids
        );
        let (replication_block_ids, invalidated_files) =
            self.recover_removed_locations(worker_id, block_ids);
        if invalidated_files > 0 {
            warn!(
                "worker {} {} invalidated {} cache files to UFS-only",
                worker_id, reason, invalidated_files
            );
        }
        if replication_block_ids.is_empty() {
            return;
        }
        let Some(replication_handler) = replication_handler else {
            return;
        };
        let count = replication_block_ids.len();
        if let Err(e) =
            replication_handler.report_under_replicated_blocks(worker_id, replication_block_ids)
        {
            error!(
                "Errors on reporting under-replicated {} {} blocks from worker {}. err: {:?}",
                count, reason, worker_id, e
            );
        }
    }

    /// Apply worker reports to a follower's local location view only. This
    /// method never updates BlockMap, returns delete commands, or schedules
    /// replication, quota, blacklist, or lost-worker cleanup work.
    pub fn passive_block_report(
        &self,
        list: BlockReportList,
        worker_session_id: Option<&str>,
    ) -> FsResult<()> {
        if !self.follower_worker_state_enabled()
            || self.master_monitor.follower_readiness_snapshot().role
                != curvine_raft::raft::RoleState::Follower
        {
            return err_box!("Passive worker reports are not enabled on this master");
        }

        let _serial = self.follower_block_report_lock.write();
        let report_snapshot = self.master_monitor.follower_readiness_snapshot();
        if self.master_monitor.is_active() || report_snapshot.role != RoleState::Follower {
            return err_box!("Passive worker reports are not accepted by the active master");
        }
        self.reset_passive_view_for_current_epoch();
        let worker_session_id = {
            let wm = self.worker_manager.read();
            if list.cluster_id != wm.cluster_id {
                return err_box!(
                    "Registered cluster_id mismatch, expected {}, actual: {}",
                    wm.cluster_id,
                    list.cluster_id
                );
            }
            let Some(worker) = wm.get_worker(list.worker_id) else {
                return Err(FsError::in_progress_msg(format!(
                    "{NOT_REGISTERED_PREFIX} worker {} must complete registration before reporting blocks",
                    list.worker_id
                )));
            };
            if worker.status == WorkerStatus::Lost {
                return Err(FsError::in_progress_msg(format!(
                    "{NOT_REGISTERED_PREFIX} worker {} has expired on this follower",
                    list.worker_id
                )));
            }
            if !worker_session_id
                .is_some_and(|session| !session.is_empty() && session == worker.worker_session_id)
            {
                return Err(FsError::in_progress_msg(format!(
                    "{NOT_REGISTERED_PREFIX} worker {} report does not match its current registration session",
                    list.worker_id
                )));
            }
            worker.worker_session_id.clone()
        };

        let worker_id = list.worker_id;
        let report_id = list.report_id;
        let total_len = list.total_len;
        let full_report = list.full_report;
        if self
            .follower_block_report_state
            .reconcile_pending(worker_id)
        {
            return Err(FsError::io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                format!(
                    "full block report reconciliation is still running for worker {}",
                    worker_id
                ),
            )));
        }
        if !full_report
            && self
                .follower_block_report_state
                .requires_full_report(worker_id)
        {
            return Err(FsError::in_progress_msg(format!(
                "ResyncRequired: worker {} must complete a full report before incremental reports",
                worker_id
            )));
        }
        let now = LocalTime::mills();
        self.follower_block_report_state
            .observe_worker(worker_id, false);

        if !full_report
            && list.blocks.iter().any(|block| {
                matches!(
                    block.status,
                    BlockReportStatus::Finalized
                        | BlockReportStatus::Writing
                        | BlockReportStatus::Quarantined
                )
            })
        {
            self.follower_full_report_tracker
                .invalidate_session(worker_id, now);
        }

        let progress = self.follower_full_report_tracker.collect(&list, now);
        if full_report && !matches!(&progress, FullReportProgress::Duplicate) {
            self.follower_block_report_state
                .require_full_report(worker_id);
        }
        let mut full_report_inventory = match progress {
            FullReportProgress::Duplicate => None,
            FullReportProgress::InFlight => {
                return Err(FsError::io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "full block report {} from worker {} is still being processed",
                        report_id, worker_id
                    ),
                )));
            }
            FullReportProgress::Complete(inventory) => Some(inventory),
            FullReportProgress::Partial => None,
            FullReportProgress::CapacityExceeded => {
                return Err(FsError::io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "follower full block report inventory limit reached for worker {}",
                        worker_id
                    ),
                )))
            }
            FullReportProgress::Restart => {
                // This follower never received the batches before this one, so
                // the round cannot complete here. Drop the accumulator without
                // applying the batch; the worker replays the whole round with a
                // new id when the leader asks it to restart.
                warn!(
                    "full block report {} from worker {} is missing its earlier batches on the follower: dropping the round",
                    report_id, worker_id
                );
                return Ok(());
            }
        };

        // Record adds whose inode has not reached this follower's applied
        // journal state yet. A report is acknowledged only if every deferred
        // entry fits in the bounded queue.
        let observed_contact_sequence = self
            .master_monitor
            .follower_readiness_snapshot()
            .leader_contact_sequence;
        let mut batch = Vec::with_capacity(list.blocks.len());
        let mut deferred_reports = Vec::new();
        let mut clear_deferred = Vec::new();
        for item in list.blocks {
            let location = BlockLocation::new(worker_id, item.storage_type);
            match item.status {
                BlockReportStatus::Deleted => {
                    batch.push((false, item.id, location));
                    clear_deferred.push(item.id);
                }
                // Unreadable on that worker: drop the location, as the leader does.
                BlockReportStatus::Quarantined => {
                    batch.push((false, item.id, location));
                    clear_deferred.push(item.id);
                }
                BlockReportStatus::Finalized | BlockReportStatus::Writing => {
                    let is_finalized = item.status == BlockReportStatus::Finalized;
                    let inode_state = match self.block_inode_state(item.id) {
                        Ok(state) => state,
                        Err(error) => {
                            if let Some(inventory) = full_report_inventory.take() {
                                self.follower_full_report_tracker.abort(
                                    worker_id,
                                    report_id,
                                    total_len,
                                    list.batch_index,
                                    inventory,
                                    now,
                                );
                            }
                            return Err(error);
                        }
                    };
                    match inode_state {
                        BlockInodeState::File => {
                            if is_finalized {
                                batch.push((true, item.id, location));
                            }
                            clear_deferred.push(item.id);
                        }
                        BlockInodeState::Missing | BlockInodeState::NotFile => {
                            let remove_if_missing = full_report || is_finalized;
                            if is_finalized || remove_if_missing {
                                deferred_reports.push(DeferredBlockReport {
                                    worker_id,
                                    block_id: item.id,
                                    storage_type: item.storage_type,
                                    add_if_file: is_finalized,
                                    remove_if_missing,
                                    leader_contact_sequence: observed_contact_sequence,
                                });
                            }
                        }
                    }
                }
            }
        }

        for report in deferred_reports.iter().copied() {
            if !self.follower_block_report_state.defer(report) {
                if let Some(inventory) = full_report_inventory.take() {
                    self.follower_full_report_tracker.abort(
                        worker_id,
                        report_id,
                        total_len,
                        list.batch_index,
                        inventory,
                        now,
                    );
                }
                return Err(FsError::io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "deferred block report queue is full for worker {} (limit {})",
                        worker_id, MAX_DEFERRED_FOLLOWER_REPORTS
                    ),
                )));
            }
        }

        let applied = self.apply_block_report_batch_fenced(batch, || {
            let current_snapshot = self.master_monitor.follower_readiness_snapshot();
            if self.master_monitor.is_active()
                || current_snapshot.role != RoleState::Follower
                || current_snapshot.term != report_snapshot.term
                || current_snapshot.leadership_epoch != report_snapshot.leadership_epoch
            {
                return Err(FsError::in_progress_msg(
                    "Passive worker report crossed its follower leadership epoch",
                ));
            }
            if !self
                .worker_manager
                .read()
                .get_worker(worker_id)
                .is_some_and(|worker| {
                    worker.worker_session_id == worker_session_id
                        && worker.status != WorkerStatus::Lost
                })
            {
                return Err(FsError::in_progress_msg(format!(
                    "{NOT_REGISTERED_PREFIX} worker {} session changed while applying its report",
                    worker_id
                )));
            }
            Ok(true)
        });

        let applied = match applied {
            Ok(true) => Ok(()),
            Ok(false) => Err(FsError::in_progress_msg(
                "Passive worker report crossed its follower leadership epoch",
            )),
            Err(error) => Err(error),
        };
        if let Err(error) = applied {
            if let Some(inventory) = full_report_inventory.take() {
                self.follower_full_report_tracker.abort(
                    worker_id,
                    report_id,
                    total_len,
                    list.batch_index,
                    inventory,
                    now,
                );
            }
            return Err(error);
        }

        if let Some(inventory) = full_report_inventory.take() {
            let generation = self.follower_block_report_state.begin_reconcile(worker_id);
            let job = FollowerFullBlockReconcileJob {
                worker_id,
                generation,
                term: report_snapshot.term,
                leadership_epoch: report_snapshot.leadership_epoch,
                worker_session_id,
                report_id,
                inventory,
                resume_batch_index: list.batch_index,
            };
            self.submit_follower_full_block_reconcile(job, total_len)?;
        }

        for block_id in clear_deferred {
            self.follower_block_report_state
                .remove_deferred(worker_id, block_id);
        }

        Ok(())
    }

    /// Retry unknown-inode reports after journal replay catches up. Missing or
    /// non-file inodes are discarded only with fresh leader-commit proof and an
    /// applied index that covers both the local and leader commit watermarks.
    pub fn retry_passive_block_reports(&self) -> FsResult<()> {
        if !self.follower_worker_state_enabled() {
            return Ok(());
        }

        let _serial = self.follower_block_report_lock.write();
        if self.master_monitor.is_active()
            || self.master_monitor.follower_readiness_snapshot().role
                != curvine_raft::raft::RoleState::Follower
        {
            return Ok(());
        }
        self.reset_passive_view_for_current_epoch();
        let deferred = self.follower_block_report_state.deferred_snapshot();
        let snapshot = self.master_monitor.follower_readiness_snapshot();
        let contact_timeout = Duration::from_millis(self.follower_read_contact_timeout_ms);
        let replay_is_current = |snapshot: &FollowerReadinessSnapshot| {
            snapshot.role == RoleState::Follower
                && snapshot.replay_ready
                && snapshot.leader_commit_index.is_some_and(|leader_commit| {
                    snapshot
                        .applied_index
                        .is_some_and(|applied| applied >= snapshot.commit_index.max(leader_commit))
                })
                && snapshot
                    .leader_contact_age
                    .is_some_and(|age| age <= contact_timeout)
        };
        let mut candidates = Vec::new();
        for report in deferred {
            if self
                .follower_block_report_state
                .reconcile_pending(report.worker_id)
            {
                continue;
            }
            if !replay_is_current(&snapshot)
                || snapshot.leader_contact_sequence <= report.leader_contact_sequence
            {
                continue;
            }
            candidates.push(report);
        }

        if !self.apply_deferred_block_reports_fenced(&candidates, &snapshot, contact_timeout)? {
            return Ok(());
        }
        Ok(())
    }

    fn apply_deferred_block_reports_fenced(
        &self,
        reports: &[DeferredBlockReport],
        initial_snapshot: &FollowerReadinessSnapshot,
        contact_timeout: Duration,
    ) -> FsResult<bool> {
        let replay_is_current = |snapshot: &FollowerReadinessSnapshot| {
            snapshot.role == RoleState::Follower
                && snapshot.replay_ready
                && snapshot.leader_commit_index.is_some_and(|leader_commit| {
                    snapshot
                        .applied_index
                        .is_some_and(|applied| applied >= snapshot.commit_index.max(leader_commit))
                })
                && snapshot
                    .leader_contact_age
                    .is_some_and(|age| age <= contact_timeout)
        };
        let mut resolved = Vec::with_capacity(reports.len());
        for chunk in reports.chunks(Self::BLOCK_REPORT_WRITE_CHUNK) {
            let mut fs_dir = self.fs_dir.write();
            let current_snapshot = self.master_monitor.follower_readiness_snapshot();
            if self.master_monitor.is_active()
                || !replay_is_current(&current_snapshot)
                || current_snapshot.leadership_epoch != initial_snapshot.leadership_epoch
            {
                return Ok(false);
            }

            let mut batch = Vec::with_capacity(chunk.len());
            let mut resolved_chunk = Vec::with_capacity(chunk.len());
            for report in chunk {
                if current_snapshot.leader_contact_sequence <= report.leader_contact_sequence {
                    continue;
                }
                match fs_dir.block_inode_state(report.block_id)? {
                    BlockInodeState::File => {
                        if report.add_if_file {
                            batch.push((
                                true,
                                report.block_id,
                                BlockLocation::new(report.worker_id, report.storage_type),
                            ));
                        }
                        resolved_chunk.push((report.worker_id, report.block_id));
                    }
                    BlockInodeState::Missing | BlockInodeState::NotFile => {
                        if report.remove_if_missing {
                            batch.push((
                                false,
                                report.block_id,
                                BlockLocation::with_id(report.worker_id),
                            ));
                        }
                        resolved_chunk.push((report.worker_id, report.block_id));
                    }
                }
            }

            if !batch.is_empty() {
                fs_dir.block_report(batch)?;
            }
            resolved.extend(resolved_chunk);
        }

        let final_snapshot = self.master_monitor.follower_readiness_snapshot();
        if self.master_monitor.is_active()
            || !replay_is_current(&final_snapshot)
            || final_snapshot.leadership_epoch != initial_snapshot.leadership_epoch
        {
            return Ok(false);
        }
        for (worker_id, block_id) in resolved {
            self.follower_block_report_state
                .mark_deferred_resolved(worker_id, block_id);
        }
        Ok(true)
    }

    /// Submit the follower's stale-location scan without retaining the global
    /// report writer. The tracker owns the bounded inventory slot until this
    /// job either completes or resets the report session.
    fn submit_follower_full_block_reconcile(
        &self,
        job: FollowerFullBlockReconcileJob,
        total_len: u64,
    ) -> FsResult<()> {
        let worker_id = job.worker_id;
        let report_id = job.report_id;
        let generation = job.generation;
        let job_slot = Arc::new(Mutex::new(Some(job)));
        let task_slot = job_slot.clone();
        let fs = self.clone();
        match self
            .full_block_reconcile_executor
            .fixed_try_spawn(worker_id as i64, move || {
                if let Some(job) = task_slot.lock().take() {
                    fs.run_follower_full_block_reconcile(job);
                }
            }) {
            Ok(()) => Ok(()),
            Err(error) => {
                let Some(job) = job_slot.lock().take() else {
                    return err_box!(
                        "follower full report reconcile submission failed after task start"
                    );
                };
                self.follower_block_report_state
                    .fail_reconcile(worker_id, generation);
                self.follower_full_report_tracker.abort(
                    worker_id,
                    report_id,
                    total_len,
                    job.resume_batch_index,
                    job.inventory,
                    LocalTime::mills(),
                );
                error!(
                    "submit follower full block report reconcile for worker {} failed: {}",
                    worker_id, error
                );
                Err(FsError::io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "follower full block report reconciliation could not be queued for worker {}",
                        worker_id
                    ),
                )))
            }
        }
    }

    fn run_follower_full_block_reconcile(&self, job: FollowerFullBlockReconcileJob) {
        if !self
            .follower_block_report_state
            .reconcile_is_current(job.worker_id, job.generation)
        {
            return;
        }

        // The namespace scan can be large. Do it outside the follower report
        // lock; pending state rejects other reports for this worker and defers
        // replay reconciliation, so its location set cannot change meanwhile.
        let stale_block_ids = {
            let fs_dir = self.fs_dir.read();
            fs_dir.get_worker_block_ids(job.worker_id).map(|existing| {
                existing
                    .into_iter()
                    .filter(|block_id| !job.inventory.blocks().contains(block_id))
                    .collect::<Vec<_>>()
            })
        };
        self.finish_follower_full_block_reconcile(job, stale_block_ids);
    }

    fn follower_reconcile_context_current(&self, job: &FollowerFullBlockReconcileJob) -> bool {
        let snapshot = self.master_monitor.follower_readiness_snapshot();
        if self.master_monitor.is_active()
            || snapshot.role != RoleState::Follower
            || snapshot.term != job.term
            || snapshot.leadership_epoch != job.leadership_epoch
        {
            return false;
        }

        let worker_matches = self
            .worker_manager
            .read()
            .get_worker(job.worker_id)
            .is_some_and(|worker| {
                worker.worker_session_id == job.worker_session_id
                    && worker.status != WorkerStatus::Lost
            });
        worker_matches
            && self
                .follower_block_report_state
                .reconcile_is_current(job.worker_id, job.generation)
    }

    fn finish_follower_full_block_reconcile(
        &self,
        job: FollowerFullBlockReconcileJob,
        stale_block_ids: FsResult<Vec<i64>>,
    ) {
        let _serial = self.follower_block_report_lock.write();
        if !self
            .follower_block_report_state
            .reconcile_is_current(job.worker_id, job.generation)
        {
            return;
        }

        let stale_block_ids = match stale_block_ids {
            Ok(block_ids) if self.follower_reconcile_context_current(&job) => block_ids,
            Ok(_) => {
                self.fail_follower_full_block_reconcile(&job, "fencing context changed");
                return;
            }
            Err(error) => {
                self.fail_follower_full_block_reconcile(&job, &error.to_string());
                return;
            }
        };

        let stale_block_count = stale_block_ids.len();
        let batch = stale_block_ids
            .into_iter()
            .map(|block_id| (false, block_id, BlockLocation::with_id(job.worker_id)))
            .collect();
        match self.apply_block_report_batch_fenced(batch, || {
            Ok(self.follower_reconcile_context_current(&job))
        }) {
            Ok(true) => {}
            Ok(false) => {
                self.fail_follower_full_block_reconcile(
                    &job,
                    "fencing context changed during apply",
                );
                return;
            }
            Err(error) => {
                self.fail_follower_full_block_reconcile(&job, &error.to_string());
                return;
            }
        }

        // The worker or Raft role may have changed while chunked removals were
        // applied. Leave the view unreadable and require a new report if so.
        if !self.follower_reconcile_context_current(&job) {
            self.fail_follower_full_block_reconcile(&job, "fencing context changed during apply");
            return;
        }

        if !self.follower_block_report_state.finish_reconcile(
            job.worker_id,
            job.generation,
            job.inventory.blocks(),
        ) {
            return;
        }
        self.follower_full_report_tracker
            .finish(job.worker_id, job.report_id, LocalTime::mills());
        if stale_block_count > 0 {
            info!(
                "follower full block report reconciled {} stale block locations for worker {}",
                stale_block_count, job.worker_id
            );
        }
    }

    fn fail_follower_full_block_reconcile(
        &self,
        job: &FollowerFullBlockReconcileJob,
        reason: &str,
    ) {
        if self
            .follower_block_report_state
            .fail_reconcile(job.worker_id, job.generation)
        {
            // The report RPC has already returned success. Drop its inventory
            // and round so the next Running heartbeat requests a fresh report.
            self.follower_full_report_tracker.reset(job.worker_id);
            warn!(
                "follower full block report reconcile failed for worker {}: {}; requesting a fresh report",
                job.worker_id, reason
            );
        }
    }

    fn submit_full_block_reconcile(
        &self,
        worker_id: u32,
        reported_blocks: HashSet<i64>,
        replication_handler: Option<MasterReplicationHandler>,
    ) -> FsResult<()> {
        let should_spawn = {
            let mut reconciles = self.full_block_reconciles.lock();
            let state = reconciles
                .entry(worker_id)
                .or_insert_with(|| FullBlockReconcileState {
                    running: false,
                    generation: 0,
                    pending: None,
                });
            state.generation = state.generation.saturating_add(1);
            let generation = state.generation;
            state.pending = Some(FullBlockReconcileJob {
                generation,
                reported_blocks,
            });
            if state.running {
                false
            } else {
                state.running = true;
                true
            }
        };

        if !should_spawn {
            return Ok(());
        }

        let fs = self.clone();
        let res = self
            .full_block_reconcile_executor
            .fixed_spawn(worker_id as i64, move || {
                fs.run_full_block_reconcile(worker_id, replication_handler);
            });
        if let Err(e) = &res {
            self.full_block_reconciles.lock().remove(&worker_id);
            error!("submit full block report reconcile for worker {worker_id} failed: {e}");
        }
        res?;
        Ok(())
    }

    fn run_full_block_reconcile(
        &self,
        worker_id: u32,
        replication_handler: Option<MasterReplicationHandler>,
    ) {
        loop {
            let job = {
                let mut reconciles = self.full_block_reconciles.lock();
                match reconciles.get_mut(&worker_id) {
                    Some(state) => match state.pending.take() {
                        Some(v) => v,
                        None => {
                            reconciles.remove(&worker_id);
                            return;
                        }
                    },
                    None => return,
                }
            };

            if !self.is_full_block_reconcile_current(worker_id, job.generation) {
                info!(
                    "skip stale full block report reconcile for worker {}, generation {}",
                    worker_id, job.generation
                );
                continue;
            }

            match self.reconcile_full_block_report(worker_id, job.generation, job.reported_blocks) {
                Ok(stale_block_ids) => {
                    let stale_block_count = stale_block_ids.len();
                    if stale_block_count > 0 {
                        info!(
                            "full block report reconciled {} stale block locations for worker {}",
                            stale_block_count, worker_id
                        );
                        if let Some(replication_handler) = &replication_handler {
                            if let Err(e) = replication_handler
                                .report_under_replicated_blocks(worker_id, stale_block_ids)
                            {
                                error!(
                                    "Errors on reporting under-replicated {} blocks from full block report reconciliation. err: {:?}",
                                    stale_block_count, e
                                );
                            }
                        }
                    }
                }
                Err(e) => {
                    error!(
                        "full block report reconcile for worker {} failed: {}",
                        worker_id, e
                    );
                }
            }
        }
    }

    fn reconcile_full_block_report(
        &self,
        worker_id: u32,
        generation: u64,
        reported_blocks: HashSet<i64>,
    ) -> FsResult<Vec<i64>> {
        let existing_blocks = {
            let fs_dir = self.fs_dir.read();
            fs_dir.get_worker_block_ids(worker_id)?
        };

        let mut stale_block_ids = Vec::new();
        let mut batch = Vec::new();
        for block_id in existing_blocks {
            if !reported_blocks.contains(&block_id) {
                batch.push((false, block_id, BlockLocation::with_id(worker_id)));
                stale_block_ids.push(block_id);
            }
        }

        {
            let reconciles = self.full_block_reconciles.lock();
            if !reconciles
                .get(&worker_id)
                .map(|state| state.generation == generation)
                .unwrap_or(false)
            {
                info!(
                    "skip stale full block report reconcile apply for worker {}, generation {}",
                    worker_id, generation
                );
                return Ok(Vec::new());
            }

            // Prune and apply stay under the generation lock: an incremental
            // report bumps the generation under this lock before it marks or
            // adds a location, so it cannot land in between and have its new
            // marker pruned or its re-added location removed. Lock order:
            // full_block_reconciles -> worker_manager, full_block_reconciles -> fs_dir.
            #[cfg(test)]
            {
                // Bind first: an `if let` on the guard would hold it while parked.
                let gate = self.reconcile_prune_gate.lock().take();
                if let Some(gate) = gate {
                    let _ = gate.recv_timeout(Duration::from_secs(5));
                }
            }
            // Markers for blocks no longer reported are stale (extent gone).
            self.worker_manager
                .write()
                .retain_worker_quarantine(worker_id, &reported_blocks);

            if !batch.is_empty() {
                self.apply_block_report_batch(batch)?;
            }
        }

        Ok(stale_block_ids)
    }

    /// A block report is independent evidence of inode ids that were allocated
    /// in the past: block ids embed the inode id. Raise the allocator above the
    /// highest reported inode id so an id recovered by no other source (e.g. an
    /// upgrade restart restoring an old-format checkpoint without a watermark)
    /// can never be reissued while stale replicas of its blocks still exist.
    /// The raise is monotonic, applied at most once per report, and memory-only
    /// until the next checkpoint persists it.
    fn raise_inode_id_floor(&self, blocks: &[BlockReportInfo]) {
        let Some(max_inode_id) = blocks
            .iter()
            .filter_map(|block| Self::reported_inode_id(block.id))
            .max()
        else {
            return;
        };
        if let Err(e) = self.fs_dir.read().update_last_inode_id(max_inode_id) {
            warn!("failed to raise inode id floor from block report: {e}");
        }
    }

    /// Inode id encoded in a reported block id, or `None` when the block id
    /// cannot carry one. Blocks belong to files, never to the root, and a
    /// non-positive block id would mask to a nonsense inode id that could
    /// exhaust the allocator.
    fn reported_inode_id(block_id: i64) -> Option<i64> {
        if block_id <= 0 {
            return None;
        }
        let inode_id = InodeId::get_id(block_id);
        (inode_id > ROOT_INODE_ID).then_some(inode_id)
    }

    /// Applies block-report location updates in bounded chunks so the global
    /// fs_dir write lock is held only briefly per chunk. Each entry is an
    /// independent add/remove for one block location, so chunk boundaries do
    /// not break cross-entry invariants.
    fn apply_block_report_batch(&self, batch: Vec<(bool, i64, BlockLocation)>) -> FsResult<()> {
        self.apply_block_report_batch_fenced(batch, || Ok(true))
            .map(|_| ())
    }

    /// Apply block-location chunks only after acquiring the namespace writer
    /// and validating the caller's fence under that same lock. A role change
    /// after the check cannot let an active writer overtake this chunk: active
    /// block-report and replication updates use the same fs_dir writer.
    fn apply_block_report_batch_fenced<F>(
        &self,
        batch: Vec<(bool, i64, BlockLocation)>,
        mut validate: F,
    ) -> FsResult<bool>
    where
        F: FnMut() -> FsResult<bool>,
    {
        if batch.is_empty() {
            return validate();
        }

        let mut iter = batch.into_iter();
        loop {
            let chunk: Vec<_> = iter.by_ref().take(Self::BLOCK_REPORT_WRITE_CHUNK).collect();
            if chunk.is_empty() {
                break;
            }
            let mut fs_dir = self.fs_dir.write();
            if !validate()? {
                return Ok(false);
            }
            fs_dir.block_report(chunk)?;
        }
        Ok(true)
    }

    fn is_full_block_reconcile_current(&self, worker_id: u32, generation: u64) -> bool {
        self.full_block_reconciles
            .lock()
            .get(&worker_id)
            .map(|state| state.generation == generation)
            .unwrap_or(false)
    }

    pub fn delete_locations(&self, worker_id: u32) -> FsResult<LostWorkerLocationCleanup> {
        let removed_block_ids = {
            let fs_dir = self.fs_dir.write();
            let removed = fs_dir.delete_locations(worker_id)?;
            // Markers go with the lost worker; a rejoin re-reports them. Cleared
            // under fs_dir: a rejoining worker's Quarantined report marks under
            // fs_dir.read(), so it lands wholly before or after this cleanup and
            // its marker cannot be erased. Lock order fs_dir -> worker_manager.
            self.worker_manager
                .write()
                .clear_worker_quarantine(worker_id);
            #[cfg(test)]
            {
                let gate = self.lost_worker_cleanup_gate.lock().take();
                if let Some(gate) = gate {
                    let _ = gate.recv_timeout(Duration::from_secs(5));
                }
            }
            removed
        };
        let (replication_block_ids, invalidated_files) =
            self.recover_removed_locations(worker_id, &removed_block_ids);

        Ok(LostWorkerLocationCleanup {
            removed_block_ids,
            replication_block_ids,
            invalidated_files,
        })
    }

    /// After `worker_id` lost the given block locations, invalidate cache
    /// files that no replica can serve any more and schedule their surviving
    /// replicas for deletion. Returns the blocks that still need repair and
    /// how many cache files were invalidated to UFS-only.
    fn recover_removed_locations(
        &self,
        worker_id: u32,
        removed_block_ids: &[i64],
    ) -> (Vec<i64>, usize) {
        let mut invalidated = CacheInvalidationResult::default();

        for chunk in removed_block_ids.chunks(Self::LOST_WORKER_INVALIDATION_CHUNK) {
            let result = {
                let mut fs_dir = self.fs_dir.write();
                fs_dir.invalidate_lost_cache_files(chunk)
            };
            match result {
                Ok(result) => invalidated.extend(result),
                Err(e) => warn!(
                    "failed to invalidate lost cache files for worker {} ({} block ids); \\
                     continuing with normal replica recovery: {}",
                    worker_id,
                    chunk.len(),
                    e
                ),
            }
        }

        let replication_block_ids = removed_block_ids
            .iter()
            .copied()
            .filter(|block_id| !invalidated.invalidated_block_ids.contains(block_id))
            .collect();

        if !invalidated.delete_result.blocks.is_empty() {
            self.remove_worker_blocks(&invalidated.delete_result);
        }

        (replication_block_ids, invalidated.invalidated_files)
    }

    pub fn set_attr<T: AsRef<str>>(&self, path: T, opts: SetAttrOpts) -> FsResult<FileStatus> {
        self.check_mount_write(path.as_ref())?;
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(path.as_ref())?;
        let inp = self.resolve_path(&fs_dir, path.as_ref())?;
        Self::check_not_reserved_path(inp.path())?;
        Self::check_not_internal_x_attr(&opts)?;
        let status = fs_dir.set_attr(inp, opts)?;
        let completion = if self.conf.read_cache_reservation_enabled {
            let eligible = self
                .cache_creation_tracker()
                .files
                .get(&status.id)
                .is_some_and(|entry| entry.closed && !entry.published);
            if eligible {
                let prepare = (|| -> FsResult<Option<CacheCompletion>> {
                    if let Some(InodeView::File(file)) = fs_dir.store.get_inode(status.id, None)? {
                        return Ok(self.cache_completion(&file));
                    }
                    Ok(None)
                })();
                match prepare {
                    Ok(completion) => completion,
                    Err(error) => {
                        warn!("skip read-cache reservation confirmation: {error}");
                        None
                    }
                }
            } else {
                None
            }
        } else {
            None
        };
        drop(fs_dir);
        if let Some(completion) = completion {
            if let Err(error) = self.publish_cache_completion(completion) {
                warn!("skip read-cache reservation confirmation: {error}");
            }
        }
        Ok(status)
    }

    pub fn symlink<T: AsRef<str>>(
        &self,
        target: T,
        link: T,
        force: bool,
        mode: u32,
    ) -> FsResult<()> {
        self.symlink_with_owner_group(target, link, force, mode, None, None)
    }

    pub fn symlink_with_owner_group<T: AsRef<str>>(
        &self,
        target: T,
        link: T,
        force: bool,
        mode: u32,
        owner: Option<String>,
        group: Option<String>,
    ) -> FsResult<()> {
        self.check_mount_write(link.as_ref())?;
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(link.as_ref())?;
        let target = target.as_ref().to_string();
        let link = self.resolve_path(&fs_dir, link.as_ref())?;
        Self::check_not_reserved_path(link.path())?;
        self.check_path_length(link.canonical_path())?;
        fs_dir.symlink(target, link, force, mode, owner, group)
    }

    pub fn link<T: AsRef<str>>(&self, src_path: T, dst_path: T) -> FsResult<()> {
        self.check_mount_write(src_path.as_ref())?;
        self.check_mount_write(dst_path.as_ref())?;
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(src_path.as_ref())?;
        self.check_mount_write(dst_path.as_ref())?;
        let src_path = self.resolve_path(&fs_dir, src_path.as_ref())?;
        let dst_path = self.resolve_path(&fs_dir, dst_path.as_ref())?;
        Self::check_not_reserved_path(src_path.path())?;
        Self::check_not_reserved_path(dst_path.path())?;

        let src_mid = self
            .mount_table
            .covering_mount_id(src_path.canonical_path())?;
        let dst_mid = self
            .mount_table
            .covering_mount_id(dst_path.canonical_path())?;
        if src_mid != dst_mid {
            return err_ext!(FsError::cross_device(format!(
                "cannot link {} to {} across mounts",
                src_path.path(),
                dst_path.path()
            )));
        }
        self.check_path_length(dst_path.canonical_path())?;
        fs_dir.link(src_path, dst_path)
    }

    pub fn resize<T: AsRef<str>>(&self, path: T, opts: FileAllocOpts) -> FsResult<FileBlocks> {
        self.resize_by_id(path, None, opts)
    }

    pub fn resize_by_id<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        opts: FileAllocOpts,
    ) -> FsResult<FileBlocks> {
        opts.validate()?;

        let path = path.as_ref();
        self.check_mount_write(path)?;
        Self::check_not_reserved_path(path)?;
        // This snapshot only rejects individually impossible requests; it is not a
        // reservation, so concurrent fallocates may observe the same capacity.
        // Worker-side block allocation remains the hard enforcement point.
        let available = if opts.truncate {
            i64::MAX
        } else {
            self.worker_manager.read().available_bytes()
        };

        let (del_res, inode_id) = {
            let mut fs_dir = self.fs_dir.write();
            self.check_mount_write(path)?;
            let mut inode = self.resolve_file_inode_at(&fs_dir, path, inode_id)?;
            if inode_id.is_some() {
                // A by-id request may carry a stale path, so also check where
                // the inode actually lives.
                let live_path = fs_dir.get_inode_path(inode.id())?;
                Self::check_not_reserved_path(&live_path)?;
            }
            let file = inode.as_file_ref()?;
            Self::validate_alloc_capacity(file.len, file.replicas, &opts, available)?;
            self.invalidate_cache_completion(file);
            let inode_id = inode.id();
            // Journal the canonical source path: replay selects the UFS target
            // from it, and a view alias would resolve to the view (or to
            // nothing after it is unmounted).
            let canonical_path = fs_dir.get_inode_path(inode_id)?;
            let del_res = fs_dir.resize_inode(&canonical_path, &mut inode, opts)?;
            (del_res, inode_id)
        };

        if !del_res.blocks.is_empty() {
            self.remove_worker_blocks(&del_res);
        }

        let blocks = {
            let fs_dir = self.fs_dir.read();
            let inode = self.resolve_file_inode_at(&fs_dir, path, Some(inode_id))?;
            let file = inode.as_file_ref()?;
            let locs = self.get_block_locs(path, &fs_dir, file)?;
            FileBlocks::new(inode.to_file_status(path)?, locs)
        };

        Ok(blocks)
    }

    pub fn assign_worker<T: AsRef<str>>(
        &self,
        path: T,
        block: ExtendedBlock,
        client_addr: ClientAddress,
        exclude_workers: Vec<u32>,
    ) -> FsResult<LocatedBlock> {
        self.assign_worker_by_id(path, None, block, client_addr, exclude_workers)
    }

    pub fn assign_worker_by_id<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        block: ExtendedBlock,
        client_addr: ClientAddress,
        exclude_workers: Vec<u32>,
    ) -> FsResult<LocatedBlock> {
        let path = path.as_ref();
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(path)?;
        let mut inode = self.resolve_file_inode_at(&fs_dir, path, inode_id)?;
        let journal_path = fs_dir.get_inode_path(inode.id())?;

        let file = inode.as_file_ref()?;
        self.invalidate_cache_completion(file);
        let block_size = file.block_size as i64;
        let choose_workers = self.choose_worker_for_file(file, client_addr, exclude_workers)?;
        let has_spdk = {
            let wm = self.worker_manager.read();
            wm.workers_have_spdk(&choose_workers)
        };
        let block = match fs_dir.assign_worker_inode(
            &journal_path,
            &mut inode,
            block.id,
            &choose_workers,
        ) {
            Ok((block, assigned)) => {
                // Another writer is now writing this block: a pending release
                // from its creator must not drop it.
                self.forget_pre_alloc([block.id]);
                if assigned {
                    self.worker_manager.write().bind_scheduled_blocks(
                        &choose_workers,
                        block.id,
                        block_size,
                    );
                } else {
                    self.worker_manager
                        .write()
                        .unschedule_chosen_workers(&choose_workers, block_size);
                }
                block
            }
            Err(e) => {
                self.worker_manager
                    .write()
                    .unschedule_chosen_workers(&choose_workers, block_size);
                return Err(e);
            }
        };

        Ok(LocatedBlock {
            block,
            locs: choose_workers,
            has_spdk,
        })
    }

    /// Replaces the `failed` replicas of a freshly allocated, still empty
    /// last block with newly chosen workers (#2966).
    ///
    /// The client calls this when a replica fails to open before any byte is
    /// written, so the block keeps its replication factor instead of
    /// degrading. New workers exclude the current replicas, the failed ones
    /// and the client's `exclude_workers`. Duplicate `failed` ids and ids
    /// that are not replicas of the block are ignored. At most
    /// min(distinct stale replicas, file replicas - surviving replicas)
    /// workers are added, so the pending locations never exceed the
    /// replication factor; when the survivors already meet it, the stale
    /// replicas are only removed. A retry whose failed workers are already
    /// gone returns the current locations unchanged. When no worker can be
    /// chosen the error is `FsError::NoAvailableWorker`; any other worker
    /// selection error is returned as is. Errors (no worker,
    /// block already written) leave the block as it was and leak no
    /// scheduled bytes.
    ///
    /// The guard is block state (last block, empty, uncommitted, not
    /// fallocated), not writer ownership. With two writers on one path
    /// (`add_block` can hand the same pending block to a second writer), a
    /// delayed replacement request from one writer can make the pending
    /// `locs` and the scheduled-bytes binding diverge from the replicas
    /// actually being written until commit. Commit stays correct because
    /// `CommitBlock` carries the writer's own replica ids and the location
    /// store is built from them.
    #[allow(clippy::too_many_arguments)]
    pub fn replace_block_workers<T: AsRef<str>>(
        &self,
        path: T,
        inode_id: Option<i64>,
        block_id: i64,
        failed: Vec<u32>,
        client_addr: ClientAddress,
        exclude_workers: Vec<u32>,
    ) -> FsResult<LocatedBlock> {
        let path = path.as_ref();
        let mut fs_dir = self.fs_dir.write();
        self.check_mount_write(path)?;
        let mut inode = self.resolve_file_inode_at(&fs_dir, path, inode_id)?;
        let journal_path = fs_dir.get_inode_path(inode.id())?;

        let file = inode.as_file_ref()?;
        let block_size = file.block_size as i64;
        let current = file.unwritten_block_locs(block_id)?.to_vec();
        let mut stale: Vec<u32> = Vec::with_capacity(failed.len());
        for id in &failed {
            if current.iter().any(|loc| loc.worker_id == *id) && !stale.contains(id) {
                stale.push(*id);
            }
        }
        let survivors = current.len() - stale.len();
        let need = stale
            .len()
            .min((file.replicas as usize).saturating_sub(survivors));

        let (block, locs, chosen) = if stale.is_empty() {
            let block = ExtendedBlock {
                id: block_id,
                len: 0,
                alloc_opts: None,
                storage_type: file.storage_policy.storage_type,
                file_type: file.file_type,
            };
            (block, current, vec![])
        } else {
            let mut exclude: Vec<u32> = exclude_workers;
            exclude.extend(current.iter().map(|loc| loc.worker_id));
            exclude.extend(failed.iter().copied());
            let chosen = if need == 0 {
                vec![]
            } else {
                let validate = Self::validate_add_block(file, &client_addr, None)?;
                let mut ctx = ChooseContext::with_block(validate, exclude);
                ctx.replicas = need as u16;
                // Typed so the client can tell "no spare worker" from an
                // RPC failure without matching the message. Any other
                // selection error is internal and propagates unchanged.
                self.worker_manager
                    .write()
                    .choose_worker(ctx)
                    .map_err(NoAvailableWorker::into_fs_error)?
            };
            match fs_dir.replace_block_workers_inode(
                &journal_path,
                &mut inode,
                block_id,
                &stale,
                &chosen,
            ) {
                Ok((block, locs)) => (block, locs, chosen),
                Err(e) => {
                    self.worker_manager
                        .write()
                        .unschedule_chosen_workers(&chosen, block_size);
                    return Err(e);
                }
            }
        };

        // The block's replica set changed, so its creator may no longer
        // release it as an unwritten pre-allocation.
        self.forget_pre_alloc([block_id]);
        let mut wm = self.worker_manager.write();
        if !stale.is_empty() {
            let settles: Vec<SettleEntry> = stale.iter().map(|id| (block_id, 0, *id)).collect();
            wm.settle_committed_blocks(&settles);
        }
        if !chosen.is_empty() {
            wm.bind_scheduled_blocks(&chosen, block_id, block_size);
        }
        let mut located = wm.create_locate_block(&journal_path, block, &locs)?;
        located.has_spdk = wm.workers_have_spdk(&located.locs);
        Ok(located)
    }

    pub fn get_lock<T: AsRef<str>>(&self, path: T, lock: FileLock) -> FsResult<Option<FileLock>> {
        let path = path.as_ref();

        let validity = self.lock_validity();
        let fs_dir = self.fs_dir.read();
        let inp = self.resolve_path(&fs_dir, path)?;

        fs_dir.get_lock(inp, &lock, &validity)
    }

    pub fn set_lock<T: AsRef<str>>(&self, path: T, lock: FileLock) -> FsResult<Option<FileLock>> {
        let path = path.as_ref();
        self.check_mount_write(path)?;

        let validity = self.lock_validity();
        let fs_dir = self.fs_dir.write();
        self.check_mount_write(path)?;
        let inp = self.resolve_path(&fs_dir, path)?;

        fs_dir.set_lock(inp, lock, &validity)
    }

    /// Point-in-time view of the client sessions for the status surface (#1885).
    ///
    /// Hint counts come from the ownership index, so a session that owns a lot of
    /// state is visible *before* it expires.
    ///
    /// Cost: one `fs_dir.read()` and one in-memory ownership-index lookup per
    /// session, on every call. That suits polling with fleets of hundreds of
    /// mounts; a caller that needs more must page or cap. The read guard is taken
    /// per session on purpose, so metadata writers can run between lookups instead
    /// of waiting for the whole fleet.
    pub fn session_summary(&self) -> FsResult<Vec<SessionSummary>> {
        // Session times are `monotonic_ms` values: judge `live` on that clock and
        // convert to epoch ms against one (monotonic, wall) pair for the output.
        let mono_now = monotonic_ms();
        let wall_now = LocalTime::mills();
        let to_wall = |t: u64| {
            if t >= mono_now {
                wall_now.saturating_add(t - mono_now)
            } else {
                wall_now.saturating_sub(mono_now - t)
            }
        };
        // Snapshot under the read guard, then scan the ownership index without
        // it: renewals need the write side, so a status request must not hold
        // the session map across per-session index reads (#1885 review).
        let sessions: Vec<ClientSession> = self.session_map.read().sessions().cloned().collect();
        let mut summary = Vec::with_capacity(sessions.len());

        for session in sessions {
            let owners = self
                .fs_dir
                .read()
                .store
                .get_client_owners(session.client_id())?;
            let mut summary_entry = SessionSummary {
                client_id: session.client_id().to_string(),
                hostname: session.address.hostname.clone(),
                ip_addr: session.address.ip_addr.clone(),
                pid: session.pid,
                mount_point: session.mount_point.clone(),
                client_version: session.client_version.clone(),
                heartbeat_interval_ms: session.heartbeat_interval_ms,
                started_at: to_wall(session.started_at),
                last_heartbeat: to_wall(session.last_heartbeat),
                expire_at: to_wall(session.expire_at),
                live: !session.is_expired_at(mono_now),
                lock_hints: 0,
                writer_hints: 0,
            };
            for (kind, _) in owners {
                match kind {
                    OwnerKind::Lock => summary_entry.lock_hints += 1,
                    OwnerKind::Writer => summary_entry.writer_hints += 1,
                }
            }
            summary.push(summary_entry);
        }

        Ok(summary)
    }

    /// Ownership hints held by `client_id`, used by the session reaper (#1884).
    pub fn get_client_owners(&self, client_id: &str) -> FsResult<Vec<(OwnerKind, i64)>> {
        Ok(self.fs_dir.read().store.get_client_owners(client_id)?)
    }

    /// At most `limit` hints of `client_id`, optionally of one `kind`. The reaper
    /// reads only what its remaining budget can act on.
    pub fn get_client_owners_limited(
        &self,
        client_id: &str,
        kind: Option<OwnerKind>,
        limit: usize,
    ) -> FsResult<Vec<(OwnerKind, i64)>> {
        Ok(self
            .fs_dir
            .read()
            .store
            .get_client_owners_limited(client_id, kind, limit)?)
    }

    /// At most `limit` highest-inode hints of `client_id`, optionally of one
    /// `kind`. The reaper drains from the tail so each sorted `Vec` removal is
    /// an O(1) pop instead of a shift.
    pub fn get_client_owners_tail_limited(
        &self,
        client_id: &str,
        kind: Option<OwnerKind>,
        limit: usize,
    ) -> FsResult<Vec<(OwnerKind, i64)>> {
        Ok(self
            .fs_dir
            .read()
            .store
            .get_client_owners_tail_limited(client_id, kind, limit)?)
    }

    /// One bounded slice of the lock hints of every client, for the reaper's
    /// orphan pass. See `ClientOwnerIndex::scan_lock_owners`.
    #[allow(clippy::type_complexity)]
    pub fn scan_lock_owners(
        &self,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> FsResult<(Vec<(String, i64, Vec<u8>)>, Option<Vec<u8>>)> {
        Ok(self.fs_dir.read().store.scan_lock_owners(cursor, limit)?)
    }

    /// Act on one ownership hint for the session reaper (#1884).
    ///
    /// Everything that decides whether the reaper may touch `client_id` is
    /// re-checked *inside* the `fs_dir` write critical section that performs the
    /// release, so neither a heartbeat nor a step-down can slip in between the
    /// decision and the mutation:
    ///
    /// * this master is still the leader;
    /// * the session map is still in `claim.term()`'s epoch and past its grace
    ///   window;
    /// * the client is still reclaimable (see [`ReapClaim`]).
    ///
    /// The session map is only `try_read` here, never blocking (see the lock
    /// ordering note on `SessionMap`); a busy map yields [`ReapStep::Skipped`] and
    /// the hint is retried next tick. A hint that matches no state is dropped in
    /// the same critical section, so a hint a concurrent `set_lock` just recreated
    /// cannot be lost.
    pub fn reap_client_owner(
        &self,
        claim: &ReapClaim,
        kind: OwnerKind,
        ino: i64,
        now: u64,
    ) -> FsResult<ReapStep> {
        let mut fs_dir = self.fs_dir.write();
        if !self.master_monitor.is_active() || !self.claim_holds(claim, now) {
            return Ok(ReapStep::Skipped);
        }

        let client_id = claim.client_id();
        let released = match kind {
            OwnerKind::Lock => fs_dir.release_client_locks(ino, client_id)?,
            OwnerKind::Writer => Self::release_writer_locked(&mut fs_dir, ino, client_id)?,
        };
        if released {
            return Ok(ReapStep::Released);
        }

        // The hint is worthless: drop it so it is never revisited. The apply path
        // only removes hints it actually acted on.
        fs_dir.store.remove_client_owner(client_id, kind, ino)?;
        Ok(ReapStep::Stale)
    }

    /// Whether `claim` still entitles the reaper to act. Caller holds `fs_dir`.
    fn claim_holds(&self, claim: &ReapClaim, now: u64) -> bool {
        let Ok(sessions) = self.session_map.try_read() else {
            return false;
        };
        if sessions.term() != Some(claim.term()) || now < sessions.reclaim_after() {
            return false;
        }
        match claim {
            ReapClaim::Expired {
                client_id,
                started_at,
                ..
            } => sessions.is_expired_generation(client_id, *started_at, now),
            ReapClaim::Orphan { client_id, .. } => sessions.get(client_id).is_none(),
        }
    }

    /// Lock lifetime policy for this request (#1879).
    ///
    /// Config-only: session-owned locks are exempted from the legacy TTL while
    /// `client_session_lock_lease` is on, and nothing here consults liveness, so
    /// no session snapshot can go stale between this and `fs_dir`.
    fn lock_validity(&self) -> LockValidity {
        LockValidity::new(
            self.conf.lock_expire_time_ms(),
            self.conf.client_session_lock_lease,
        )
    }

    /// Release one client's writer marker and journal the fact (#1880).
    ///
    /// Idempotent: returns `false` when the marker was already gone, and logs
    /// nothing in that case, so a retry cannot grow the journal.
    pub fn release_writer(&self, ino: i64, client_id: &str) -> FsResult<bool> {
        let mut fs_dir = self.fs_dir.write();
        Self::release_writer_locked(&mut fs_dir, ino, client_id)
    }

    /// [`MasterFilesystem::release_writer`] for a caller that already holds the
    /// `fs_dir` write lock.
    fn release_writer_locked(fs_dir: &mut FsDir, ino: i64, client_id: &str) -> FsResult<bool> {
        if !fs_dir.release_writer(ino, client_id)? {
            return Ok(false);
        }
        let fs_dir_view: &FsDir = fs_dir;
        fs_dir_view
            .journal_writer
            .log_release_writer(fs_dir_view, ino, client_id)?;
        Ok(true)
    }
}

/// Why the session reaper believes it may reclaim a client's state (#1884).
///
/// The claim is re-validated under `fs_dir` before every release by
/// [`MasterFilesystem::reap_client_owner`]; both variants are bound to the epoch
/// (`term`) they were taken in, so a re-election in the middle of a tick voids
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReapClaim {
    /// The client holds the session generation `started_at`, and it is expired.
    /// A renewal keeps the lease alive; a re-registration creates a new
    /// generation. Either voids the claim.
    Expired {
        client_id: String,
        started_at: u64,
        term: u64,
    },
    /// The client has no session at all in this epoch even though the grace
    /// window has passed: it died before or during a failover and never
    /// heartbeated this leader. Any registration voids the claim.
    Orphan { client_id: String, term: u64 },
}

impl ReapClaim {
    pub fn client_id(&self) -> &str {
        match self {
            ReapClaim::Expired { client_id, .. } | ReapClaim::Orphan { client_id, .. } => client_id,
        }
    }

    pub fn term(&self) -> u64 {
        match self {
            ReapClaim::Expired { term, .. } | ReapClaim::Orphan { term, .. } => *term,
        }
    }
}

/// Outcome of [`MasterFilesystem::reap_client_owner`] for one hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReapStep {
    /// The state was released and journalled; the apply path dropped the hint.
    Released,
    /// The hint matched no state and was dropped.
    Stale,
    /// The claim no longer holds (renewed, re-registered, demoted, new epoch, or
    /// the session map was busy). Nothing changed.
    Skipped,
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_core_error::ErrorExt;
    use curvine_error::ErrorKind;
    use curvine_raft::raft::{FollowerReadinessMonitor, RoleState};
    use curvine_runtime::common::Utils;
    use curvine_runtime::sync::StateCtl;

    fn test_fs(name: &str) -> MasterFilesystem {
        test_fs_with_conf(name, |_| {})
    }

    fn test_fs_with_conf(name: &str, adjust: impl FnOnce(&mut ClusterConf)) -> MasterFilesystem {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.meta_dir = Utils::test_sub_dir(format!(
            "master-fs-resolve-test/meta-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.journal.journal_dir = Utils::test_sub_dir(format!(
            "master-fs-resolve-test/journal-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        adjust(&mut conf);
        JournalSystem::fs_only_for_test(&conf).unwrap()
    }

    fn assert_name_too_long(err: FsError) {
        assert!(matches!(err, FsError::NameTooLong(_)), "got {err:?}");
    }

    #[test]
    fn namespace_writes_enforce_path_byte_and_depth_limits() {
        let fs = test_fs_with_conf("path-limits", |conf| {
            conf.master.max_path_len = 12;
            conf.master.max_path_depth = 2;
        });
        fs.mkdir("/a/b", true).unwrap();
        fs.create("/12345678901", false).unwrap();
        assert_name_too_long(fs.mkdir("/a/b/c", true).unwrap_err());
        assert_name_too_long(fs.create("/x/y/z", true).unwrap_err());
        assert_name_too_long(fs.create("/éééééé", false).unwrap_err());
        assert_name_too_long(fs.mkdir("/123456789012", false).unwrap_err());
        assert!(!fs.exists("/x").unwrap());
    }

    #[test]
    fn default_max_path_len_leaves_room_for_the_nul_terminator() {
        let fs = test_fs("default-path-max");
        let at_limit = format!("/{}", "a".repeat(4094));
        let over_limit = format!("/{}", "a".repeat(4095));
        assert_eq!(at_limit.len(), 4095);

        fs.create(&at_limit, false).unwrap();
        assert_name_too_long(fs.create(&over_limit, false).unwrap_err());
        assert!(!fs.exists(&over_limit).unwrap());
    }

    #[test]
    fn file_status_of_a_missing_overlong_path_is_name_too_long() {
        let fs = test_fs_with_conf("status-path-limits", |conf| {
            conf.master.max_path_len = 12;
            conf.master.max_path_depth = 2;
        });
        fs.create("/12345678901", false).unwrap();
        fs.mkdir("/a/b", true).unwrap();

        // Existing paths at or under the limit keep resolving.
        fs.file_status("/12345678901").unwrap();
        fs.file_status("/a/b").unwrap();

        // A missing path over the byte limit or the depth limit is ENAMETOOLONG.
        assert_name_too_long(fs.file_status("/123456789012").unwrap_err());
        assert_name_too_long(fs.file_status("/a/b/c").unwrap_err());

        // A missing path within the limits is still a plain not-found.
        let err = fs.file_status("/short").unwrap_err();
        assert!(matches!(err, FsError::FileNotFound(_)), "got {err:?}");
    }

    #[test]
    fn namespace_rename_link_symlink_and_restore_enforce_path_limits() {
        let fs = test_fs_with_conf("path-limits-entrypoints", |conf| {
            conf.master.max_path_len = 12;
            conf.master.max_path_depth = 2;
            conf.master.trash_enabled = true;
        });
        fs.create("/src", false).unwrap();
        fs.create("/a.log", false).unwrap();

        for dst in ["/123456789012", "/a/b/c"] {
            assert_name_too_long(fs.rename("/src", dst, RenameFlags::empty()).unwrap_err());
            assert_name_too_long(fs.link("/src", dst).unwrap_err());
            assert_name_too_long(fs.symlink("/src", dst, false, 0o777).unwrap_err());
            assert!(!fs.exists(dst).unwrap());
        }
        fs.file_status("/src").unwrap();

        fs.delete_with_mode("/a.log", false, DeleteMode::Default)
            .unwrap();
        let entry = fs.list_trash().unwrap().remove(0);
        for dst in ["/123456789012", "/a/b/c"] {
            assert_name_too_long(fs.restore_trash(&entry.path, Some(dst), false).unwrap_err());
            assert!(!fs.exists(dst).unwrap());
        }
        assert_eq!(fs.list_trash().unwrap().len(), 1);
        fs.restore_trash(&entry.path, None, false).unwrap();
        fs.file_status("/a.log").unwrap();
    }

    #[test]
    fn namespace_allows_components_over_fuse_name_max() {
        let fs = test_fs("component-limits");
        let long_name = "é".repeat(128);
        let file = format!("/file{long_name}");
        let renamed = format!("/renamed{long_name}");
        let dir = format!("/dir{long_name}");
        let symlink = format!("/symlink{long_name}");

        fs.create(&file, false).unwrap();
        fs.mkdir(&dir, false).unwrap();
        fs.link(&file, &format!("{dir}/leaf")).unwrap();
        fs.rename(&file, &renamed, RenameFlags::empty()).unwrap();
        fs.symlink(&renamed, &symlink, false, 0o777).unwrap();

        fs.file_status(&renamed).unwrap();
        fs.file_status(format!("{dir}/leaf")).unwrap();
        fs.file_status(&symlink).unwrap();
    }

    /// `max_block_size` defaults to 100 GiB, wider than the `u32` an inode holds
    /// (#674 sized `block_size` at 4 GiB). A larger value used to wrap in `as u32`.
    #[test]
    fn create_rejects_a_block_size_an_inode_cannot_store() {
        let fs = test_fs("create-block-size-width");
        assert!(fs.conf.max_block_size > InodeFile::MAX_BLOCK_SIZE);
        let opts = |block_size| {
            CreateFileOptsBuilder::new()
                .block_size(block_size)
                .replicas(1)
                .build()
        };

        // 4 GiB would wrap to 0 and 5 GiB to 1 GiB.
        let too_wide = [
            1i64 << 32,
            (1i64 << 32) + (1i64 << 30),
            InodeFile::MAX_BLOCK_SIZE + 1,
        ];
        for (index, block_size) in too_wide.into_iter().enumerate() {
            let path = format!("/too-wide-{index}");
            let err = fs
                .create_with_opts(&path, opts(block_size), OpenFlags::new_create())
                .unwrap_err();
            assert!(err.to_string().contains("can store"), "{block_size}: {err}");
            assert!(
                !fs.exists(&path).unwrap(),
                "{block_size} left a file behind"
            );
        }

        // The widest storable size is still accepted, and is stored unchanged.
        let status = fs
            .create_with_opts(
                "/widest",
                opts(InodeFile::MAX_BLOCK_SIZE),
                OpenFlags::new_create(),
            )
            .unwrap();
        assert_eq!(status.block_size, InodeFile::MAX_BLOCK_SIZE);
    }

    /// An inode stores `replicas` in a `u8`; a larger configured
    /// `max_replication` must not let a count above 255 wrap.
    #[test]
    fn create_rejects_a_replica_count_an_inode_cannot_store() {
        let fs = test_fs_with_conf("create-replicas-width", |conf| {
            conf.master.max_replication = 1_000;
        });
        let opts = |replicas| CreateFileOptsBuilder::new().replicas(replicas).build();

        for replicas in [256, 300, 999] {
            let path = format!("/replicas-{replicas}");
            let err = fs
                .create_with_opts(&path, opts(replicas), OpenFlags::new_create())
                .unwrap_err();
            assert!(err.to_string().contains("can store"), "{replicas}: {err}");
            assert!(!fs.exists(&path).unwrap(), "{replicas} left a file behind");
        }

        let status = fs
            .create_with_opts("/replicas-255", opts(255), OpenFlags::new_create())
            .unwrap();
        assert_eq!(status.replicas, 255);
    }

    /// The wire carries `int32`; narrowing it with `as u16` made 65537 a valid 1.
    #[test]
    fn create_rejects_a_wire_replica_count_that_does_not_fit_u16() {
        let fs = test_fs("create-wire-replicas");
        for replicas in [65_537, i32::MAX, -1] {
            let mut proto =
                ProtoUtils::create_opts_to_pb(CreateFileOptsBuilder::new().build(), "test");
            proto.replicas = replicas;
            let opts = ProtoUtils::create_opts_from_pb(proto);
            let path = format!("/wire-{}", replicas.unsigned_abs());
            assert!(
                fs.create_with_opts(&path, opts, OpenFlags::new_create())
                    .is_err(),
                "wire replicas {replicas} was accepted"
            );
            assert!(!fs.exists(&path).unwrap());
        }
    }

    /// `open_file` with O_TRUNC overwrites the inode without going through
    /// `create_with_opts`, so it needs the same guard (review of #2813).
    #[test]
    fn open_with_truncate_rejects_options_an_inode_cannot_store() {
        let fs = test_fs_with_conf("truncate-width", |conf| {
            conf.master.max_replication = 1_000;
        });
        let opts = |block_size: i64, replicas: i32| {
            CreateFileOptsBuilder::new()
                .block_size(block_size)
                .replicas(replicas)
                .build()
        };
        let created = fs
            .create_with_opts("/f", opts(1_048_576, 2), OpenFlags::new_create())
            .unwrap();
        assert_eq!((created.block_size, created.replicas), (1_048_576, 2));

        let truncate = OpenFlags::new_write_only().set_truncate(true);
        let too_wide = [
            (1i64 << 32, 2),
            ((1i64 << 32) + (1i64 << 30), 2),
            (1_048_576, 256),
        ];
        for (block_size, replicas) in too_wide {
            let err = fs
                .open_file("/f", opts(block_size, replicas), truncate)
                .unwrap_err();
            assert!(
                err.to_string().contains("can store"),
                "{block_size}/{replicas}: {err}"
            );
            // The rejected truncate leaves the inode as it was.
            let status = fs.file_status("/f").unwrap();
            assert_eq!((status.block_size, status.replicas), (1_048_576, 2));
        }

        // A storable truncate still works and applies the new values.
        fs.open_file("/f", opts(2_097_152, 3), truncate).unwrap();
        let status = fs.file_status("/f").unwrap();
        assert_eq!((status.block_size, status.replicas), (2_097_152, 3));
    }

    fn use_current_follower_view(fs: &mut MasterFilesystem) -> FollowerReadinessMonitor {
        let readiness = FollowerReadinessMonitor::default();
        readiness.observe_raft_state(RoleState::Follower, 1, 2, 0);
        readiness.observe_applied(0);
        readiness.set_replay_ready(true);
        readiness.observe_leader_contact(1, 2, Some(0));
        fs.master_monitor = MasterMonitor::with_follower_readiness(
            StateCtl::new(RoleState::Follower.into()),
            StateCtl::new(0),
            readiness.clone(),
        );
        readiness
    }

    fn apply_test_passive_heartbeat(
        fs: &MasterFilesystem,
        status: HeartbeatStatus,
        address: WorkerAddress,
        worker_session_id: &str,
    ) -> FsResult<()> {
        let worker_id = address.worker_id;
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        let validate_cluster_id = cluster_id.clone();
        let validate_address = address.clone();
        let update_address = address.clone();
        let update_session = worker_session_id.to_string();
        fs.process_passive_worker_heartbeat(
            status,
            worker_id,
            move |wm| {
                if status == HeartbeatStatus::Start {
                    wm.validate_passive_start(&validate_cluster_id, &validate_address)
                } else {
                    Ok(())
                }
            },
            move |wm| {
                wm.heartbeat_passive(
                    &cluster_id,
                    status,
                    update_address,
                    1,
                    update_session,
                    TransferWorkerCapabilities::default(),
                    String::new(),
                    0,
                    vec![],
                    None,
                )
            },
        )
    }

    fn wait_for_follower_reconcile(fs: &MasterFilesystem, worker_id: u32) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while fs.follower_block_report_state.reconcile_pending(worker_id) {
            assert!(
                std::time::Instant::now() < deadline,
                "follower full report reconciliation timed out for worker {worker_id}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn passive_block_report_from_unregistered_worker_is_retryable() {
        let mut fs = test_fs("passive-block-report-unregistered");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);

        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        let error = fs
            .passive_block_report(
                BlockReportList {
                    cluster_id,
                    worker_id: 7,
                    full_report: false,
                    total_len: 0,
                    report_id: 0,
                    batch_index: None,
                    blocks: Vec::new(),
                },
                None,
            )
            .unwrap_err();

        assert!(matches!(error.kind(), ErrorKind::InProgress));
        assert!(error.to_string().starts_with("NotRegistered:"));
    }

    #[test]
    fn passive_block_report_from_lost_worker_keeps_registration_wire_contract() {
        use curvine_core_error::ErrorExt;

        let mut fs = test_fs("passive-block-report-lost-prefix");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);
        let mut worker = WorkerInfo::default();
        worker.address.worker_id = 7;
        worker.status = WorkerStatus::Lost;
        fs.worker_manager.write().add_test_worker(worker);
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        let error = fs
            .passive_block_report(
                BlockReportList {
                    cluster_id,
                    worker_id: 7,
                    full_report: false,
                    total_len: 0,
                    report_id: 0,
                    batch_index: None,
                    blocks: Vec::new(),
                },
                Some("old-session"),
            )
            .unwrap_err();
        let legacy =
            FsError::in_progress_msg("NotRegistered: worker 7 has expired on this follower");
        assert_eq!(error.encode(), legacy.encode());
        let decoded = FsError::decode(error.encode());
        assert!(matches!(decoded.kind(), ErrorKind::InProgress));
        assert_eq!(NOT_REGISTERED_PREFIX, "NotRegistered:");
        assert!(decoded.to_string().starts_with(NOT_REGISTERED_PREFIX));
    }

    #[test]
    fn passive_full_report_must_match_current_worker_session() {
        let mut fs = test_fs("passive-block-report-session");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);

        let address = WorkerAddress {
            worker_id: 7,
            hostname: "worker-7".to_string(),
            ..Default::default()
        };
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        fs.observe_passive_worker_heartbeat(HeartbeatStatus::Start, 7);
        fs.worker_manager
            .write()
            .heartbeat_passive(
                &cluster_id,
                HeartbeatStatus::Start,
                address,
                1,
                "current-session".to_string(),
                TransferWorkerCapabilities::default(),
                String::new(),
                0,
                vec![],
                None,
            )
            .unwrap();

        let report = || BlockReportList {
            cluster_id: cluster_id.clone(),
            worker_id: 7,
            full_report: true,
            total_len: 1,
            report_id: 10,
            batch_index: None,
            blocks: vec![BlockReportInfo::new(
                (50_000_i64 << 24) | 1,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                128,
            )],
        };
        let error = fs
            .passive_block_report(report(), Some("previous-session"))
            .unwrap_err();
        assert!(matches!(error.kind(), ErrorKind::InProgress));
        assert!(error.to_string().starts_with("NotRegistered:"));
        assert!(!fs.follower_block_report_state.worker_ready(7));

        fs.passive_block_report(report(), Some("current-session"))
            .unwrap();
        wait_for_follower_reconcile(&fs, 7);
        assert!(fs.follower_block_report_state.worker_ready(7));
        assert!(fs
            .follower_block_report_state
            .has_deferred_block((50_000_i64 << 24) | 1));
    }

    #[test]
    fn passive_start_serializes_readiness_reset_with_session_replacement() {
        let mut fs = test_fs("passive-start-session-serialization");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);

        let address = WorkerAddress {
            worker_id: 7,
            ..Default::default()
        };
        apply_test_passive_heartbeat(&fs, HeartbeatStatus::Start, address.clone(), "old-session")
            .unwrap();
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        let block_id = (50_000_i64 << 24) | 1;
        let report = |report_id| BlockReportList {
            cluster_id: cluster_id.clone(),
            worker_id: 7,
            full_report: true,
            total_len: 1,
            report_id,
            batch_index: None,
            blocks: vec![BlockReportInfo::new(
                block_id,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                128,
            )],
        };
        fs.passive_block_report(report(10), Some("old-session"))
            .unwrap();
        wait_for_follower_reconcile(&fs, 7);
        assert!(fs.follower_block_report_state.worker_ready(7));

        let rejected = fs.process_passive_worker_heartbeat(
            HeartbeatStatus::Start,
            7,
            |wm| wm.validate_passive_start("wrong-cluster", &address),
            |_| panic!("invalid Start must not update the worker"),
        );
        assert!(rejected.is_err());
        assert!(fs.follower_block_report_state.worker_ready(7));
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(7)
                .unwrap()
                .worker_session_id,
            "old-session"
        );

        let start_fs = fs.clone();
        let callback_fs = fs.clone();
        let start_cluster_id = cluster_id.clone();
        let start_update_cluster_id = cluster_id.clone();
        let start_address = address.clone();
        let (start_paused_tx, start_paused_rx) = std::sync::mpsc::channel();
        let (resume_start_tx, resume_start_rx) = std::sync::mpsc::channel();
        let start_thread = std::thread::spawn(move || {
            start_fs.process_passive_worker_heartbeat(
                HeartbeatStatus::Start,
                7,
                move |wm| wm.validate_passive_start(&start_cluster_id, &start_address),
                move |wm| {
                    assert!(callback_fs.follower_block_report_lock.try_write().is_none());
                    assert!(!callback_fs.follower_block_report_state.worker_ready(7));
                    start_paused_tx.send(()).unwrap();
                    resume_start_rx.recv().unwrap();
                    wm.heartbeat_passive(
                        &start_update_cluster_id,
                        HeartbeatStatus::Start,
                        address,
                        1,
                        "new-session".to_string(),
                        TransferWorkerCapabilities::default(),
                        String::new(),
                        0,
                        vec![],
                        None,
                    )
                },
            )
        });
        start_paused_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();

        let report_fs = fs.clone();
        let old_report = report(11);
        let (report_attempted_tx, report_attempted_rx) = std::sync::mpsc::channel();
        let (report_result_tx, report_result_rx) = std::sync::mpsc::channel();
        let report_thread = std::thread::spawn(move || {
            assert!(report_fs.follower_block_report_lock.try_write().is_none());
            report_attempted_tx.send(()).unwrap();
            report_result_tx
                .send(report_fs.passive_block_report(old_report, Some("old-session")))
                .unwrap();
        });
        report_attempted_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();

        resume_start_tx.send(()).unwrap();
        start_thread.join().unwrap().unwrap();
        let stale_report_error = report_result_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap()
            .unwrap_err();
        report_thread.join().unwrap();

        assert!(matches!(stale_report_error.kind(), ErrorKind::InProgress));
        assert!(stale_report_error.to_string().starts_with("NotRegistered:"));
        assert!(!fs.follower_block_report_state.worker_ready(7));
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(7)
                .unwrap()
                .worker_session_id,
            "new-session"
        );
    }

    #[test]
    fn follower_reconcile_runs_without_report_lock_and_old_session_cannot_finish_it() {
        let mut fs = test_fs("follower-reconcile-restart-fence");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);

        let address = WorkerAddress {
            worker_id: 7,
            ..Default::default()
        };
        apply_test_passive_heartbeat(&fs, HeartbeatStatus::Start, address.clone(), "old-session")
            .unwrap();
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        let report = |report_id| BlockReportList {
            cluster_id: cluster_id.clone(),
            worker_id: 7,
            full_report: true,
            total_len: 0,
            report_id,
            batch_index: None,
            blocks: Vec::new(),
        };

        // An empty report needs no namespace lookup on the RPC thread. Holding
        // the namespace writer therefore pauses only the asynchronous scan.
        let namespace_guard = fs.fs_dir.write();
        fs.passive_block_report(report(10), Some("old-session"))
            .unwrap();
        assert!(fs.follower_block_report_state.reconcile_pending(7));
        assert!(!fs.follower_block_report_state.worker_ready(7));
        let report_lock = fs
            .follower_block_report_lock
            .try_write()
            .expect("the completed report must release its global writer before scanning");
        drop(report_lock);
        assert!(apply_test_passive_heartbeat(
            &fs,
            HeartbeatStatus::Running,
            address.clone(),
            "old-session"
        )
        .is_ok());

        // Restart invalidates the generation while the scan still owns the old
        // inventory. A queue barrier on the same fixed executor shard proves
        // the stale job has exited before checking the new session's state.
        apply_test_passive_heartbeat(&fs, HeartbeatStatus::Start, address.clone(), "new-session")
            .unwrap();
        drop(namespace_guard);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        fs.full_block_reconcile_executor
            .fixed_try_spawn(7, move || done_tx.send(()).unwrap())
            .unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the stale reconcile should leave the executor shard");
        assert!(!fs.follower_block_report_state.worker_ready(7));

        fs.passive_block_report(report(11), Some("new-session"))
            .unwrap();
        wait_for_follower_reconcile(&fs, 7);
        assert!(fs.follower_block_report_state.worker_ready(7));
    }

    #[test]
    fn failed_follower_reconcile_requests_a_fresh_full_report() {
        let mut fs = test_fs("follower-reconcile-retry");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);

        let address = WorkerAddress {
            worker_id: 7,
            ..Default::default()
        };
        apply_test_passive_heartbeat(&fs, HeartbeatStatus::Start, address.clone(), "session-7")
            .unwrap();
        fs.follower_block_report_state.require_full_report(7);
        let report = BlockReportList {
            cluster_id: fs.worker_manager.read().cluster_id.clone(),
            worker_id: 7,
            full_report: true,
            total_len: 1,
            report_id: 10,
            batch_index: None,
            blocks: vec![BlockReportInfo::new(
                1,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                1,
            )],
        };
        let inventory = match fs
            .follower_full_report_tracker
            .collect(&report, LocalTime::mills())
        {
            FullReportProgress::Complete(inventory) => inventory,
            _ => panic!("test report should be complete"),
        };
        let snapshot = fs.master_monitor.follower_readiness_snapshot();
        let generation = fs.follower_block_report_state.begin_reconcile(7);
        let job = FollowerFullBlockReconcileJob {
            worker_id: 7,
            generation,
            term: snapshot.term,
            leadership_epoch: snapshot.leadership_epoch,
            worker_session_id: "session-7".to_string(),
            report_id: 10,
            inventory,
            resume_batch_index: None,
        };

        fs.finish_follower_full_block_reconcile(
            job,
            Err(FsError::io(std::io::Error::other("injected scan failure"))),
        );
        assert!(!fs.follower_block_report_state.reconcile_pending(7));
        assert!(!fs.follower_block_report_state.worker_ready(7));
        let retry =
            apply_test_passive_heartbeat(&fs, HeartbeatStatus::Running, address, "session-7")
                .unwrap_err();
        assert!(retry.to_string().starts_with("ResyncRequired:"));

        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        fs.passive_block_report(
            BlockReportList {
                cluster_id,
                worker_id: 7,
                full_report: true,
                total_len: 0,
                report_id: 11,
                batch_index: None,
                blocks: Vec::new(),
            },
            Some("session-7"),
        )
        .unwrap();
        wait_for_follower_reconcile(&fs, 7);
        assert!(fs.follower_block_report_state.worker_ready(7));
    }

    #[test]
    fn follower_stale_chunk_rechecks_role_after_acquiring_namespace_writer() {
        let mut fs = test_fs("follower-reconcile-promotion-fence");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        let readiness = use_current_follower_view(&mut fs);

        let address = WorkerAddress {
            worker_id: 7,
            ..Default::default()
        };
        apply_test_passive_heartbeat(&fs, HeartbeatStatus::Start, address, "session-7").unwrap();
        fs.follower_block_report_state.require_full_report(7);
        let snapshot = fs.master_monitor.follower_readiness_snapshot();
        let generation = fs.follower_block_report_state.begin_reconcile(7);
        let job = FollowerFullBlockReconcileJob {
            worker_id: 7,
            generation,
            term: snapshot.term,
            leadership_epoch: snapshot.leadership_epoch,
            worker_session_id: "session-7".to_string(),
            report_id: 10,
            inventory: FullReportInventory::without_slot(HashSet::new()),
            resume_batch_index: None,
        };
        let block_id = 1_i64;

        // Hold FsDir so the stale chunk can only validate after this test has
        // promoted the node and installed the authoritative location.
        let namespace_guard = fs.fs_dir.write();
        let chunk_fs = fs.clone();
        let (attempted_tx, attempted_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let chunk = std::thread::spawn(move || {
            assert!(chunk_fs.follower_reconcile_context_current(&job));
            attempted_tx.send(()).unwrap();
            let result = chunk_fs.apply_block_report_batch_fenced(
                vec![(false, block_id, BlockLocation::with_id(7))],
                || Ok(chunk_fs.follower_reconcile_context_current(&job)),
            );
            result_tx.send(result).unwrap();
        });
        attempted_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("stale chunk should start while namespace writer is held");

        readiness.observe_raft_state(RoleState::Leader, 2, 1, 0);
        fs.master_monitor.journal_ctl.set_state(RoleState::Leader);
        namespace_guard
            .add_block_location(block_id, BlockLocation::with_id(7))
            .unwrap();
        drop(namespace_guard);

        assert!(!result_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("stale chunk should recheck the promoted role")
            .unwrap());
        chunk.join().unwrap();
        assert_eq!(
            fs.fs_dir
                .read()
                .get_block_locations(block_id)
                .unwrap()
                .iter()
                .map(|location| location.worker_id)
                .collect::<Vec<_>>(),
            vec![7],
            "a follower stale chunk must not delete a location installed after promotion"
        );
    }

    #[test]
    fn deferred_replay_rechecks_commit_fence_under_namespace_writer() {
        let mut fs = test_fs("deferred-replay-promotion-fence");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        let readiness = use_current_follower_view(&mut fs);
        let report = DeferredBlockReport {
            worker_id: 7,
            block_id: 1,
            storage_type: StorageType::Disk,
            add_if_file: true,
            remove_if_missing: true,
            leader_contact_sequence: 0,
        };
        let initial_snapshot = fs.master_monitor.follower_readiness_snapshot();

        let namespace_guard = fs.fs_dir.write();
        namespace_guard
            .add_block_location(report.block_id, BlockLocation::with_id(report.worker_id))
            .unwrap();
        let replay_fs = fs.clone();
        let replay_snapshot = initial_snapshot.clone();
        let (attempted_tx, attempted_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let replay = std::thread::spawn(move || {
            attempted_tx.send(()).unwrap();
            let result = replay_fs.apply_deferred_block_reports_fenced(
                &[report],
                &replay_snapshot,
                Duration::from_secs(5),
            );
            result_tx.send(result).unwrap();
        });
        attempted_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("deferred replay should start while namespace writer is held");

        readiness.observe_raft_state(RoleState::Leader, 2, 1, 0);
        fs.master_monitor.journal_ctl.set_state(RoleState::Leader);
        drop(namespace_guard);

        assert!(!result_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("deferred replay should recheck role under the writer")
            .unwrap());
        replay.join().unwrap();
        assert_eq!(
            fs.fs_dir
                .read()
                .get_block_locations(1)
                .unwrap()
                .iter()
                .map(|location| location.worker_id)
                .collect::<Vec<_>>(),
            vec![7],
            "deferred replay must not remove locations after leadership changes"
        );
    }

    #[test]
    fn follower_resyncs_surviving_worker_after_term_change() {
        let mut fs = test_fs("follower-term-worker-resync");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);

        // The fixture replicates while it still serves writes; switching it to a
        // follower afterwards is what fences the namespace.
        let file_path = "/term-resync.log";
        let block_id = replication_file(&fs, file_path);
        let readiness = use_current_follower_view(&mut fs);
        assert!(!fs.master_monitor.is_serving());
        let mut address = WorkerInfo::default().address;
        address.worker_id = 100;
        apply_test_passive_heartbeat(&fs, HeartbeatStatus::Start, address.clone(), "session-100")
            .unwrap();
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        let full_report = |report_id, total_len, blocks| BlockReportList {
            cluster_id: cluster_id.clone(),
            worker_id: 100,
            full_report: true,
            total_len,
            report_id,
            batch_index: None,
            blocks,
        };
        fs.passive_block_report(
            full_report(
                10,
                1,
                vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    128,
                )],
            ),
            Some("session-100"),
        )
        .unwrap();
        wait_for_follower_reconcile(&fs, 100);
        assert!(fs
            .follower_get_block_locations_if_ready(file_path)
            .unwrap()
            .is_some());

        readiness.observe_raft_state(RoleState::Follower, 2, 3, 0);
        readiness.observe_leader_contact(2, 3, Some(0));
        let resync_signal = apply_test_passive_heartbeat(
            &fs,
            HeartbeatStatus::Running,
            address.clone(),
            "session-100",
        )
        .unwrap_err();
        assert!(matches!(resync_signal.kind(), ErrorKind::InProgress));
        assert!(resync_signal.to_string().starts_with("ResyncRequired:"));
        assert!(fs
            .follower_get_block_locations_if_ready(file_path)
            .unwrap()
            .is_none());

        let incremental_error = fs
            .passive_block_report(
                BlockReportList {
                    cluster_id: cluster_id.clone(),
                    worker_id: 100,
                    full_report: false,
                    total_len: 0,
                    report_id: 0,
                    batch_index: None,
                    blocks: Vec::new(),
                },
                Some("session-100"),
            )
            .unwrap_err();
        assert!(incremental_error.to_string().starts_with("ResyncRequired:"));

        let later_block_id = (50_000_i64 << 24) | 99;
        fs.passive_block_report(
            full_report(
                11,
                2,
                vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    128,
                )],
            ),
            Some("session-100"),
        )
        .unwrap();
        assert!(apply_test_passive_heartbeat(
            &fs,
            HeartbeatStatus::Running,
            address.clone(),
            "session-100",
        )
        .is_ok());
        fs.passive_block_report(
            full_report(
                11,
                2,
                vec![BlockReportInfo::new(
                    later_block_id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    128,
                )],
            ),
            Some("session-100"),
        )
        .unwrap();
        wait_for_follower_reconcile(&fs, 100);
        assert!(fs
            .follower_get_block_locations_if_ready(file_path)
            .unwrap()
            .is_some());
        apply_test_passive_heartbeat(&fs, HeartbeatStatus::Running, address, "session-100")
            .unwrap();
    }

    #[test]
    fn passive_block_report_defers_unknown_inode_until_fresh_replay_contact() {
        let mut fs = test_fs("passive-block-report-replay");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        let readiness = use_current_follower_view(&mut fs);

        let address = WorkerAddress {
            worker_id: 7,
            hostname: "worker-7".to_string(),
            ..Default::default()
        };
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        fs.worker_manager
            .write()
            .heartbeat_passive(
                &cluster_id,
                HeartbeatStatus::Running,
                address,
                1,
                "worker-session-7".to_string(),
                TransferWorkerCapabilities::default(),
                String::new(),
                0,
                vec![],
                None,
            )
            .unwrap();
        fs.observe_passive_worker_heartbeat(HeartbeatStatus::Running, 7);

        let block_id = (50_000_i64 << 24) | 1;
        fs.passive_block_report(
            BlockReportList {
                cluster_id,
                worker_id: 7,
                full_report: true,
                total_len: 1,
                report_id: 10,
                batch_index: None,
                blocks: vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    128,
                )],
            },
            Some("worker-session-7"),
        )
        .unwrap();

        wait_for_follower_reconcile(&fs, 7);

        assert_eq!(fs.follower_block_report_state.deferred_len(), 1);
        fs.retry_passive_block_reports().unwrap();
        assert_eq!(fs.follower_block_report_state.deferred_len(), 1);

        // Only accepted current-term leader traffic after the report can
        // authorize treating the still-missing inode as a stale worker block.
        readiness.observe_leader_contact(1, 2, None);
        fs.retry_passive_block_reports().unwrap();
        assert_eq!(fs.follower_block_report_state.deferred_len(), 1);

        // A known remote watermark that the local FSM has not applied cannot
        // authorize removal of a report whose inode is still missing locally.
        readiness.observe_leader_contact(1, 2, Some(10));
        fs.retry_passive_block_reports().unwrap();
        assert_eq!(fs.follower_block_report_state.deferred_len(), 1);

        readiness.observe_raft_state(RoleState::Follower, 1, 2, 10);
        readiness.observe_applied(10);
        readiness.observe_leader_contact(1, 2, Some(10));
        fs.retry_passive_block_reports().unwrap();
        assert_eq!(fs.follower_block_report_state.deferred_len(), 0);
        assert!(fs.follower_block_report_state.worker_ready(7));
    }

    #[test]
    fn follower_location_reads_filter_to_any_safe_replica_per_block() {
        let mut fs = test_fs("follower-location-readiness");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);

        // Replicate first: namespace writes are fenced once this node follows.
        let file_path = "/replicated.log";
        let block_id = replication_file(&fs, file_path);
        // The empty file is created while this node still serves writes; the
        // case below only needs it to exist once the node is a follower.
        fs.create_with_opts(
            "/empty.log",
            CreateFileOpts::with_create(false),
            OpenFlags::new_create(),
        )
        .unwrap();
        use_current_follower_view(&mut fs);
        assert!(!fs.master_monitor.is_serving());
        let mut worker = WorkerInfo::default();
        worker.address.worker_id = 400;
        fs.add_test_worker(worker);
        for worker_id in [100, 200, 300, 400] {
            fs.observe_passive_worker_heartbeat(HeartbeatStatus::Running, worker_id);
        }

        assert!(fs
            .follower_get_block_locations_if_ready(file_path)
            .unwrap()
            .is_none());
        fs.follower_block_report_state
            .mark_full_report_complete(100);
        for worker_id in [300, 400] {
            fs.follower_block_report_state
                .mark_full_report_complete(worker_id);
        }
        for worker_id in [200, 300, 400] {
            fs.fs_dir
                .write()
                .add_block_location(block_id, BlockLocation::with_id(worker_id))
                .unwrap();
        }
        {
            let mut wm = fs.worker_manager.write();
            wm.worker_map.workers.get_mut(&100).unwrap().last_update = LocalTime::mills();
            wm.worker_map.workers.get_mut(&300).unwrap().status = WorkerStatus::Blacklist;
            wm.worker_map.workers.get_mut(&400).unwrap().last_update =
                LocalTime::mills().saturating_sub(fs.conf.worker_blacklist_interval_ms() + 1);
        }

        let locations = fs
            .follower_get_block_locations_if_ready(file_path)
            .unwrap()
            .expect("one safe replica should keep the block readable");
        assert_eq!(locations.block_locs.len(), 1);
        assert_eq!(
            locations.block_locs[0]
                .locs
                .iter()
                .map(|address| address.worker_id)
                .collect::<Vec<_>>(),
            vec![100],
            "unready, blacklisted, and heartbeat-stale replicas must be omitted"
        );

        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&100)
            .unwrap()
            .status = WorkerStatus::Lost;
        assert!(
            fs.follower_get_block_locations_if_ready(file_path)
                .unwrap()
                .is_none(),
            "a block with no safe replicas must fall back to the leader"
        );

        assert!(fs
            .follower_get_block_locations_if_ready("/empty.log")
            .unwrap()
            .is_some());
    }

    #[test]
    fn follower_read_lock_is_shared_and_fails_fast_during_report_writes() {
        let mut fs = test_fs("follower-read-lock-contention");
        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);

        // Replicate first: namespace writes are fenced once this node follows.
        let file_path = "/read-lock.log";
        replication_file(&fs, file_path);
        use_current_follower_view(&mut fs);
        assert!(!fs.master_monitor.is_serving());
        fs.observe_passive_worker_heartbeat(HeartbeatStatus::Running, 100);
        fs.follower_block_report_state
            .mark_full_report_complete(100);
        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&100)
            .unwrap()
            .last_update = LocalTime::mills();
        assert!(fs
            .follower_get_block_locations_if_ready(file_path)
            .unwrap()
            .is_some());

        let first_read = fs.follower_block_report_lock.try_read().unwrap();
        let second_read = fs.follower_block_report_lock.try_read().unwrap();
        assert!(
            fs.follower_block_report_lock.try_write().is_none(),
            "a report writer must not interleave with a location snapshot"
        );
        drop(second_read);
        drop(first_read);

        let report_guard = fs.follower_block_report_lock.write();
        let read_fs = fs.clone();
        let read_path = file_path.to_string();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            result_tx
                .send(read_fs.follower_get_block_locations_if_ready(read_path))
                .unwrap();
        });
        let result = result_rx
            .recv_timeout(Duration::from_millis(250))
            .expect("read RPC must fail fast instead of waiting for a report scan")
            .unwrap();
        assert!(result.is_none());
        drop(report_guard);
        reader.join().unwrap();
    }

    // Seeds an entry under the reserved root through FsDir, since the public
    // API refuses to create anything inside /.Trash.
    fn seed_trash_entry(fs: &MasterFilesystem, name: &str) -> (String, i64) {
        let mut fs_dir = fs.fs_dir.write();
        let root = InodePath::resolve(fs_dir.root_ptr(), trash::TRASH_ROOT, &fs_dir.store).unwrap();
        if !root.is_full() {
            fs_dir.mkdir(root, MkdirOpts::with_create(true)).unwrap();
        }

        let path = format!("{}/{}", trash::TRASH_ROOT, name);
        let inp = InodePath::resolve(fs_dir.root_ptr(), &path, &fs_dir.store).unwrap();
        let inp = fs_dir
            .create_file(inp, CreateFileOpts::with_create(false))
            .unwrap();
        let inode_id = inp.get_last_inode().unwrap().id();
        (path, inode_id)
    }

    fn test_fs_with_trash(name: &str) -> MasterFilesystem {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.trash_enabled = true;
        conf.master.meta_dir = Utils::test_sub_dir(format!(
            "master-fs-trash-test/meta-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.journal.journal_dir = Utils::test_sub_dir(format!(
            "master-fs-trash-test/journal-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        JournalSystem::fs_only_for_test(&conf).unwrap()
    }

    fn assert_file_not_found_roundtrip(err: &FsError) {
        assert!(
            matches!(err.kind(), ErrorKind::FileNotFound),
            "expected FileNotFound, got {:?}",
            err.kind()
        );
        let decoded = FsError::decode(err.encode());
        assert!(
            matches!(decoded.kind(), ErrorKind::FileNotFound),
            "expected FileNotFound after encode/decode, got {:?}",
            decoded.kind()
        );
        assert!(
            matches!(decoded, FsError::FileNotFound(_)),
            "decoded error collapsed away from FileNotFound: {}",
            decoded
        );
    }

    #[test]
    fn missing_parent_surfaces_file_not_found_for_create_and_mkdir() {
        let fs = test_fs("check-parent-missing");

        // A missing parent must surface FileNotFound (ENOENT) instead of the
        // generic EIO, and the kind must survive wire encoding so the client
        // can classify the failure as a namespace race.
        let err = fs.create("/no_such_dir/file.log", false).unwrap_err();
        assert_file_not_found_roundtrip(&err);

        let err = fs.mkdir("/no_such_dir/sub", false).unwrap_err();
        assert_file_not_found_roundtrip(&err);

        // Negative control: with the parent present both calls succeed, so the
        // branch cannot collapse into a blanket not-found for every create.
        fs.mkdir("/ok", false).unwrap();
        fs.create("/ok/file.log", false).unwrap();
    }

    #[test]
    fn fallocate_rejects_growth_larger_than_available_capacity() {
        let opts = FileAllocOpts::with_alloc(200, FileAllocMode::DEFAULT);
        let err = MasterFilesystem::validate_alloc_capacity(20, 2, &opts, 359).unwrap_err();
        assert!(matches!(err, FsError::DiskOutOfSpace(_)));
    }

    #[test]
    fn fallocate_accepts_exact_available_capacity() {
        let opts = FileAllocOpts::with_alloc(200, FileAllocMode::DEFAULT);
        assert!(MasterFilesystem::validate_alloc_capacity(20, 2, &opts, 360).is_ok());
    }

    #[test]
    fn truncate_growth_does_not_require_physical_capacity() {
        let opts = FileAllocOpts::with_truncate(200);
        assert!(MasterFilesystem::validate_alloc_capacity(20, 2, &opts, 0).is_ok());
    }

    fn replication_file(fs: &MasterFilesystem, path: &str) -> i64 {
        for worker_id in [100, 200, 300] {
            let mut worker = WorkerInfo::default();
            worker.address.worker_id = worker_id;
            fs.add_test_worker(worker);
        }
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(2)
            .build();
        fs.create_with_opts(path, opts, OpenFlags::new_create())
            .unwrap();
        let block = fs
            .add_block(
                path,
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        let block_id = block.block.id;
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(100))
            .unwrap();
        block_id
    }

    /// File whose single block has lost its only location.
    fn file_with_zero_location_block(fs: &MasterFilesystem, path: &str) -> i64 {
        let block_id = replication_file(fs, path);
        let mut commit = CommitBlock::from(&LocatedBlock::default());
        commit.block_id = block_id;
        commit.block_len = 4096;
        commit.locations = vec![BlockLocation::with_id(100)];
        fs.complete_file(path, None, 4096, vec![commit], "", false, None)
            .unwrap();
        fs.fs_dir
            .write()
            .block_report(vec![(false, block_id, BlockLocation::with_id(100))])
            .unwrap();
        assert!(fs
            .fs_dir
            .read()
            .get_block_locations(block_id)
            .unwrap()
            .is_empty());
        block_id
    }

    /// Delete lists a block with no location (empty entry); counts unaffected.
    #[test]
    fn delete_result_lists_block_with_no_location_left() {
        let fs = test_fs("delete-result-zero-location");
        let path = "/delete-result-zero-location.log";
        let block_id = file_with_zero_location_block(&fs, path);

        let del_res = {
            let mut fs_dir = fs.fs_dir.write();
            let inp = InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store).unwrap();
            fs_dir.delete(&inp, false).unwrap()
        };

        assert_eq!(
            del_res.blocks.get(&block_id).map(Vec::len),
            Some(0),
            "the block must be listed with an empty location list"
        );
        assert_eq!(del_res.inodes, 1);
        assert_eq!(del_res.bytes, 0, "no replica bytes are freed");
    }

    /// Through `MasterFilesystem::delete`: the empty entry releases the
    /// creator's pre-allocation but sends no DeleteBlock to any worker.
    #[test]
    fn delete_releases_pre_alloc_without_delete_block_for_zero_location() {
        let fs = test_fs("delete-zero-location-prealloc");
        let path = "/delete-zero-location-prealloc.log";
        let block_id = file_with_zero_location_block(&fs, path);
        fs.register_pre_alloc(
            block_id,
            PreAllocBlock {
                stamps: vec![],
                alloc_ms: 0,
            },
        );

        let del_res = fs.delete(path, false).unwrap();
        assert_eq!(del_res.inodes, 1);
        assert_eq!(del_res.bytes, 0);
        assert!(!fs.has_pre_alloc(block_id), "release right dropped");

        let mut wm = fs.worker_manager.write();
        for worker_id in [100, 200, 300] {
            assert!(
                wm.block_map.handle_heartbeat(worker_id).is_empty(),
                "no DeleteBlock for worker {worker_id}"
            );
        }
    }

    /// Same through truncate.
    #[test]
    fn resize_lists_truncated_block_with_no_location() {
        let fs = test_fs("resize-zero-location");
        let path = "/resize-zero-location.log";
        let block_id = file_with_zero_location_block(&fs, path);

        let del_res = {
            let mut fs_dir = fs.fs_dir.write();
            let inp = InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store).unwrap();
            fs_dir
                .resize(&inp, FileAllocOpts::with_truncate(0))
                .unwrap()
        };

        assert_eq!(del_res.blocks.get(&block_id).map(Vec::len), Some(0));
        assert_eq!(fs.file_status(path).unwrap().len, 0);
    }

    /// `TtlAction::Delete` file whose single committed block lost its only
    /// location; `ufs_mtime` makes it UFS-backed (`Both`).
    fn cache_file_with_zero_location_block(fs: &MasterFilesystem, path: &str) -> i64 {
        for worker_id in [100, 200, 300] {
            let mut worker = WorkerInfo::default();
            worker.address.worker_id = worker_id;
            fs.add_test_worker(worker);
        }
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(2)
            .ttl_action(TtlAction::Delete)
            .build();
        fs.create_with_opts(path, opts, OpenFlags::new_create())
            .unwrap();
        let block = fs
            .add_block(
                path,
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        let block_id = block.block.id;
        let mut commit = CommitBlock::from(&LocatedBlock::default());
        commit.block_id = block_id;
        commit.block_len = 4096;
        commit.locations = vec![BlockLocation::with_id(100)];
        fs.complete_file(path, None, 4096, vec![commit], "", false, None)
            .unwrap();
        fs.set_attr(path, SetAttrOptsBuilder::new().ufs_mtime(123).build())
            .unwrap();
        fs.fs_dir
            .write()
            .block_report(vec![(false, block_id, BlockLocation::with_id(100))])
            .unwrap();
        block_id
    }

    /// Same through free.
    #[test]
    fn free_result_lists_block_with_no_location() {
        let fs = test_fs("free-zero-location");
        let path = "/free-zero-location.log";
        let block_id = cache_file_with_zero_location_block(&fs, path);

        let free_res = {
            let mut fs_dir = fs.fs_dir.write();
            let inp = InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store).unwrap();
            fs_dir.free(&inp, false).unwrap()
        };

        assert_eq!(free_res.blocks.get(&block_id).map(Vec::len), Some(0));
        assert_eq!(free_res.inodes, 1);
        assert_eq!(free_res.bytes, 0);
    }

    /// Same through cache invalidation.
    #[test]
    fn cache_invalidation_lists_block_with_no_location() {
        let fs = test_fs("invalidate-zero-location");
        let path = "/invalidate-zero-location.log";
        let block_id = cache_file_with_zero_location_block(&fs, path);

        let result = fs
            .fs_dir
            .write()
            .invalidate_lost_cache_files(&[block_id])
            .unwrap();

        assert!(result.invalidated_block_ids.contains(&block_id));
        assert_eq!(result.invalidated_files, 1);
        assert_eq!(
            result.delete_result.blocks.get(&block_id).map(Vec::len),
            Some(0)
        );
    }

    #[test]
    fn lost_worker_cleanup_reports_invalidated_cache_files() {
        let fs = test_fs("lost-worker-invalidated-cache");
        let path = "/lost-worker-invalidated-cache.log";
        let block_id = replication_file(&fs, path);
        let mut commit = CommitBlock::from(&LocatedBlock::default());
        commit.block_id = block_id;
        commit.block_len = 4096;
        commit.locations = vec![BlockLocation::with_id(100)];
        fs.complete_file(path, None, 4096, vec![commit], "", false, None)
            .unwrap();
        fs.set_attr(
            path,
            SetAttrOptsBuilder::new()
                .ttl_action(TtlAction::Delete)
                .ufs_mtime(123)
                .build(),
        )
        .unwrap();
        assert!(fs.file_status(path).unwrap().storage_policy.both_exists());

        let cleanup = fs.delete_locations(100).unwrap();

        assert_eq!(cleanup.removed_block_ids, vec![block_id]);
        assert_eq!(cleanup.invalidated_files, 1);
        assert!(cleanup.replication_block_ids.is_empty());
        assert!(fs.file_status(path).unwrap().storage_policy.ufs_only());
        assert!(fs
            .fs_dir
            .read()
            .get_block_locations(block_id)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn multiblock_open_preserves_order_and_filters_current_worker_state() {
        for count in [0, 1, 16, 256] {
            let fs = test_fs(&format!("multiblock-open-{count}"));
            let worker = |id, status| {
                let mut worker = WorkerInfo::default();
                worker.address.worker_id = id;
                worker.status = status;
                worker
            };
            for id in [100, 200] {
                fs.add_test_worker(worker(id, WorkerStatus::Live));
            }
            let path = "/multiblock";
            fs.create_with_opts(
                path,
                CreateFileOptsBuilder::new()
                    .block_size(1_048_576)
                    .replicas(2)
                    .build(),
                OpenFlags::new_create(),
            )
            .unwrap();
            let mut commits = Vec::new();
            let mut previous = None;
            for index in 0..count {
                let located = fs
                    .add_block(
                        path,
                        None,
                        ClientAddress::default(),
                        commits.clone(),
                        vec![],
                        index * 1_048_576,
                        previous,
                    )
                    .unwrap();
                previous = Some(located.block.clone());
                commits.push(CommitBlock {
                    block_id: located.block.id,
                    block_len: 1_048_576,
                    locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
                });
            }
            fs.complete_file(
                path,
                None,
                count * 1_048_576,
                commits.clone(),
                "",
                false,
                None,
            )
            .unwrap();
            let expected_ids = commits
                .iter()
                .map(|block| block.block_id)
                .collect::<Vec<_>>();
            let check = |blocks: FileBlocks, workers: &[u32]| {
                assert_eq!(blocks.status.len, count * 1_048_576);
                assert_eq!(
                    blocks
                        .block_locs
                        .iter()
                        .map(|block| block.block.id)
                        .collect::<Vec<_>>(),
                    expected_ids
                );
                for block in blocks.block_locs {
                    assert_eq!(block.block.len, 1_048_576);
                    assert_eq!(
                        block
                            .locs
                            .iter()
                            .map(|loc| loc.worker_id)
                            .collect::<Vec<_>>(),
                        workers
                    );
                }
            };
            check(fs.get_block_locations(path).unwrap(), &[100, 200]);
            check(
                fs.open_file(path, CreateFileOpts::with_create(false), OpenFlags::new(0))
                    .unwrap(),
                &[100, 200],
            );
            let details = fs.get_file_block_details(path).unwrap();
            assert_eq!(
                details
                    .blocks
                    .iter()
                    .map(|block| block.block_id)
                    .collect::<Vec<_>>(),
                expected_ids
            );

            fs.add_test_worker(worker(100, WorkerStatus::Blacklist));
            check(fs.get_block_locations(path).unwrap(), &[200]);
            fs.add_test_worker(worker(200, WorkerStatus::Decommission));
            if count == 0 {
                check(fs.get_block_locations(path).unwrap(), &[]);
            } else {
                assert!(fs
                    .get_block_locations(path)
                    .unwrap_err()
                    .to_string()
                    .contains("all replicas has been lost"));
            }
        }
    }

    #[test]
    fn replication_state_rejects_deleted_block() {
        let fs = test_fs("replication-state-deleted");
        let path = "/replication-state-deleted.log";
        let block_id = replication_file(&fs, path);
        assert!(fs
            .fs_dir
            .read()
            .replication_block_state(block_id)
            .unwrap()
            .is_some());

        fs.delete(path, false).unwrap();
        let mut fs_dir = fs.fs_dir.write();
        assert!(fs_dir.replication_block_state(block_id).unwrap().is_none());
        assert!(!fs_dir
            .add_replication_location_if_needed(
                block_id,
                BlockLocation::with_id(200),
                &fs.worker_manager.read()
            )
            .unwrap());
    }

    #[test]
    fn replication_state_rejects_overwritten_block() {
        let fs = test_fs("replication-state-overwritten");
        let path = "/replication-state-overwritten.log";
        let old_block_id = replication_file(&fs, path);

        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(2)
            .build();
        fs.create_with_opts(path, opts, OpenFlags::new_create().set_overwrite(true))
            .unwrap();

        let mut fs_dir = fs.fs_dir.write();
        assert!(fs_dir
            .replication_block_state(old_block_id)
            .unwrap()
            .is_none());
        assert!(!fs_dir
            .add_replication_location_if_needed(
                old_block_id,
                BlockLocation::with_id(200),
                &fs.worker_manager.read()
            )
            .unwrap());
    }

    #[test]
    fn corrupted_deletion_queues_the_block_for_re_replication() {
        use crate::master::replication::master_replication_manager::MasterReplicationManager;

        let fs = test_fs("corrupted-deletion-re-replication");
        let block_id = replication_file(&fs, "/corrupted-re-replication.log");
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();

        let mut conf = ClusterConf::format();
        conf.master.block_replication_enabled = true;
        let rt = Arc::new(curvine_runtime::runtime::AsyncRuntime::single());
        let manager = MasterReplicationManager::new(&fs, &conf, &rt, &fs.worker_manager).unwrap();
        let handler = || Some(MasterReplicationHandler::new(manager.clone()));
        let report = |worker_id, corrupted| BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id,
            full_report: false,
            total_len: 0,
            blocks: vec![BlockReportInfo {
                corrupted,
                ..BlockReportInfo::with_deleted(block_id, 0)
            }],
        };

        // A plain deletion does not ask for a new replica.
        fs.block_report(report(200, false), handler()).unwrap();
        assert!(!manager.has_pending_repair(block_id));

        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();
        let result = fs.block_report(report(200, true), handler()).unwrap();
        assert_eq!(result.corrupt_blocks, vec![block_id]);
        assert!(manager.has_pending_repair(block_id));
        let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        assert_eq!(
            locations.iter().map(|l| l.worker_id).collect::<Vec<_>>(),
            vec![100]
        );
    }

    #[test]
    fn under_replicated_commit_ids_filters_by_target_replicas_and_data() {
        let mk = |id, len, workers: &[u32]| CommitBlock {
            block_id: id,
            block_len: len,
            locations: workers
                .iter()
                .copied()
                .map(BlockLocation::with_id)
                .collect(),
        };
        let commits = vec![
            mk(1, 64, &[100, 200]),      // under-replicated (2 < 3)
            mk(2, 64, &[100, 200, 300]), // full replicas (3 == 3)
            mk(3, 0, &[100]),            // empty block
            mk(4, 64, &[]),              // no locations
        ];

        assert_eq!(under_replicated_commit_ids(&commits, 3), vec![1]);
        assert!(under_replicated_commit_ids(&commits, 1).is_empty());
    }

    fn three_replica_test_env(
        name: &str,
        path: &str,
    ) -> (
        MasterFilesystem,
        i64,
        Arc<crate::master::replication::master_replication_manager::MasterReplicationManager>,
        MasterReplicationHandler,
    ) {
        use crate::master::replication::master_replication_manager::MasterReplicationManager;

        let fs = test_fs(name);
        for worker_id in [100, 200, 300] {
            let mut worker = WorkerInfo::default();
            worker.address.worker_id = worker_id;
            fs.add_test_worker(worker);
        }
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(3)
            .client_name("client-1".to_string())
            .build();
        fs.create_with_opts(path, opts, OpenFlags::new_create())
            .unwrap();
        let block = fs
            .add_block(
                path,
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        let mut conf = ClusterConf::format();
        conf.master.block_replication_enabled = true;
        let rt = Arc::new(curvine_runtime::runtime::AsyncRuntime::single());
        let manager = MasterReplicationManager::new(&fs, &conf, &rt, &fs.worker_manager).unwrap();
        let handler = MasterReplicationHandler::new(manager.clone());
        (fs, block.block.id, manager, handler)
    }

    #[test]
    fn complete_file_close_enqueues_under_replicated_committed_block() {
        let path = "/under-replicated-close.log";
        let (fs, block_id, manager, handler) =
            three_replica_test_env("under-replicated-close", path);

        let commit = CommitBlock {
            block_id,
            block_len: 128,
            locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
        };
        fs.complete_file_with_opts(
            path,
            None,
            128,
            vec![commit],
            "client-1",
            CompleteFileOptions {
                only_flush: false,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();

        assert_eq!(
            fs.fs_dir
                .read()
                .get_block_locations(block_id)
                .unwrap()
                .len(),
            2
        );
        assert!(manager.has_pending_repair(block_id));
    }

    #[test]
    fn complete_file_full_replicas_does_not_enqueue_repair() {
        let path = "/full-replica-close.log";
        let (fs, block_id, manager, handler) = three_replica_test_env("full-replica-close", path);

        let commit = CommitBlock {
            block_id,
            block_len: 128,
            locations: vec![
                BlockLocation::with_id(100),
                BlockLocation::with_id(200),
                BlockLocation::with_id(300),
            ],
        };
        fs.complete_file_with_opts(
            path,
            None,
            128,
            vec![commit],
            "client-1",
            CompleteFileOptions {
                only_flush: false,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();

        assert!(!manager.has_pending_repair(block_id));
    }

    #[test]
    fn complete_file_only_flush_defers_repair_until_close() {
        let path = "/under-replicated-flush-then-close.log";
        let (fs, block_id, manager, handler) =
            three_replica_test_env("under-replicated-flush-then-close", path);

        let commit = CommitBlock {
            block_id,
            block_len: 128,
            locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
        };
        // Flush must not trigger replication while the file is still open.
        fs.complete_file_with_opts(
            path,
            None,
            128,
            vec![commit],
            "client-1",
            CompleteFileOptions {
                only_flush: true,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert!(!manager.has_pending_repair(block_id));

        // Closing from an unrelated writer leaves `client-1` open (`!is_complete()`),
        // so repair must still wait until the last writer closes the file.
        fs.complete_file_with_opts(
            path,
            None,
            128,
            vec![],
            "other-client",
            CompleteFileOptions {
                only_flush: false,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert!(!manager.has_pending_repair(block_id));

        // Closing later with no new commits still catches the degraded tail block.
        fs.complete_file_with_opts(
            path,
            None,
            128,
            vec![],
            "client-1",
            CompleteFileOptions {
                only_flush: false,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert_eq!(
            fs.fs_dir
                .read()
                .get_block_locations(block_id)
                .unwrap()
                .len(),
            2
        );
        assert!(manager.has_pending_repair(block_id));
    }

    #[test]
    fn add_block_defers_under_replicated_previous_block_until_close() {
        let path = "/under-replicated-add-block.log";
        let (fs, block_0, manager, handler) =
            three_replica_test_env("under-replicated-add-block", path);

        let commit_0 = CommitBlock {
            block_id: block_0,
            block_len: 256,
            locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
        };
        let next = fs
            .add_block(
                path,
                None,
                ClientAddress::default(),
                vec![commit_0],
                vec![],
                256,
                Some(ExtendedBlock::new(
                    block_0,
                    256,
                    StorageType::Disk,
                    FileType::File,
                )),
            )
            .unwrap();

        assert_ne!(next.block.id, block_0);
        // Writable file must not trigger repair before final close.
        assert!(!manager.has_pending_repair(block_0));
        assert!(!manager.has_pending_repair(next.block.id));

        let commit_1 = CommitBlock {
            block_id: next.block.id,
            block_len: 128,
            locations: vec![
                BlockLocation::with_id(100),
                BlockLocation::with_id(200),
                BlockLocation::with_id(300),
            ],
        };
        fs.complete_file_with_opts(
            path,
            None,
            384,
            vec![commit_1],
            "client-1",
            CompleteFileOptions {
                only_flush: false,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();

        assert!(manager.has_pending_repair(block_0));
        assert!(!manager.has_pending_repair(next.block.id));
    }

    #[test]
    fn two_block_hflush_add_block_close_repairs_degraded_interior_block() {
        let path = "/two-block-hflush-close.log";
        let (fs, block_0, manager, handler) =
            three_replica_test_env("two-block-hflush-close", path);

        // Step 1: hflush block_0 at 2/3 replicas (drains client commit_blocks).
        let commit_0 = CommitBlock {
            block_id: block_0,
            block_len: 256,
            locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
        };
        fs.complete_file_with_opts(
            path,
            None,
            256,
            vec![commit_0],
            "client-1",
            CompleteFileOptions {
                only_flush: true,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert!(!manager.has_pending_repair(block_0));

        // Step 2: allocate block_1 with an empty commit_blocks list.
        let next = fs
            .add_block(
                path,
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                256,
                Some(ExtendedBlock::new(
                    block_0,
                    256,
                    StorageType::Disk,
                    FileType::File,
                )),
            )
            .unwrap();
        let block_1 = next.block.id;
        assert!(!manager.has_pending_repair(block_0));

        // Step 3: close file committing healthy 3/3 block_1; interior block_0 must still be queued.
        let commit_1 = CommitBlock {
            block_id: block_1,
            block_len: 128,
            locations: vec![
                BlockLocation::with_id(100),
                BlockLocation::with_id(200),
                BlockLocation::with_id(300),
            ],
        };
        fs.complete_file_with_opts(
            path,
            None,
            384,
            vec![commit_1],
            "client-1",
            CompleteFileOptions {
                only_flush: false,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();

        assert!(manager.has_pending_repair(block_0));
        assert!(!manager.has_pending_repair(block_1));
    }

    #[test]
    fn truncate_clears_deferred_under_replicated_blocks() {
        let path = "/truncate-clears-deferred.log";
        let (fs, block_0, manager, handler) =
            three_replica_test_env("truncate-clears-deferred", path);
        let inode_id = InodeId::get_id(block_0);

        // Defer block_0 at 2/3 replicas while the writer remains open.
        let commit_0 = CommitBlock {
            block_id: block_0,
            block_len: 128,
            locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
        };
        fs.complete_file_with_opts(
            path,
            None,
            128,
            vec![commit_0],
            "client-1",
            CompleteFileOptions {
                only_flush: true,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert!(fs.has_deferred_under_replicated(inode_id));
        assert!(!manager.has_pending_repair(block_0));

        // Truncate removes block_0 and must clear its deferred entry.
        let trunc_opts = CreateFileOptsBuilder::new()
            .replicas(3)
            .client_name("client-2".to_string())
            .build();
        fs.open_file(path, trunc_opts, OpenFlags::new_create().set_truncate(true))
            .unwrap();
        assert!(!fs.has_deferred_under_replicated(inode_id));

        // Closing the remaining writer must not emit a stale repair for deleted block_0.
        fs.complete_file_with_opts(
            path,
            None,
            0,
            vec![],
            "client-2",
            CompleteFileOptions {
                only_flush: false,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert!(!fs.has_deferred_under_replicated(inode_id));
        assert!(!manager.has_pending_repair(block_0));
    }

    #[test]
    fn free_clears_deferred_under_replicated_blocks() {
        let path = "/free-clears-deferred.log";
        let fs = test_fs("free-clears-deferred");
        for worker_id in [100, 200, 300] {
            let mut worker = WorkerInfo::default();
            worker.address.worker_id = worker_id;
            fs.add_test_worker(worker);
        }
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(3)
            .ttl_ms(60_000)
            .ttl_action(TtlAction::Delete)
            .client_name("client-1".to_string())
            .build();
        fs.create_with_opts(path, opts, OpenFlags::new_create())
            .unwrap();
        let block = fs
            .add_block(
                path,
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        let block_0 = block.block.id;
        let inode_id = InodeId::get_id(block_0);
        let mut conf = ClusterConf::format();
        conf.master.block_replication_enabled = true;
        let rt = Arc::new(curvine_runtime::runtime::AsyncRuntime::single());
        let manager =
            crate::master::replication::master_replication_manager::MasterReplicationManager::new(
                &fs,
                &conf,
                &rt,
                &fs.worker_manager,
            )
            .unwrap();
        let handler = MasterReplicationHandler::new(manager.clone());

        let commit_0 = CommitBlock {
            block_id: block_0,
            block_len: 128,
            locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
        };
        fs.complete_file_with_opts(
            path,
            None,
            128,
            vec![commit_0],
            "client-1",
            CompleteFileOptions {
                only_flush: true,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert!(fs.has_deferred_under_replicated(inode_id));

        // Free removes the file's blocks without going through release_deleted_blocks.
        let free_res = fs.free(path, false).unwrap();
        assert_eq!(free_res.inodes, 1);
        assert!(!fs.has_deferred_under_replicated(inode_id));
        assert!(!manager.has_pending_repair(block_0));
    }

    #[test]
    fn rename_replace_clears_deferred_under_replicated_blocks() {
        let dst_path = "/rename-dst.log";
        let src_path = "/rename-src.log";
        let (fs, block_0, manager, handler) =
            three_replica_test_env("rename-replace-clears-deferred", dst_path);
        let dst_inode_id = InodeId::get_id(block_0);

        // Defer block_0 at 2/3 replicas while the destination file remains open.
        let commit_0 = CommitBlock {
            block_id: block_0,
            block_len: 128,
            locations: vec![BlockLocation::with_id(100), BlockLocation::with_id(200)],
        };
        fs.complete_file_with_opts(
            dst_path,
            None,
            128,
            vec![commit_0],
            "client-1",
            CompleteFileOptions {
                only_flush: true,
                return_file_blocks: false,
                set_attr_opts: None,
                release_block_id: None,
            },
            Some(&handler),
        )
        .unwrap();
        assert!(fs.has_deferred_under_replicated(dst_inode_id));
        assert!(!manager.has_pending_repair(block_0));

        // Replacing dst via rename must prune block_0 from deferred_under_replicated.
        let src_opts = CreateFileOptsBuilder::new()
            .replicas(3)
            .client_name("client-2".to_string())
            .build();
        fs.create_with_opts(src_path, src_opts, OpenFlags::new_create())
            .unwrap();
        fs.complete_file_with_opts(
            src_path,
            None,
            0,
            vec![],
            "client-2",
            CompleteFileOptions::default(),
            Some(&handler),
        )
        .unwrap();

        fs.rename(src_path, dst_path, RenameFlags::empty()).unwrap();
        assert!(!fs.has_deferred_under_replicated(dst_inode_id));
        assert!(!manager.has_pending_repair(block_0));
    }

    /// Quarantined report: location dropped, marker set, delete cleared, repair queued.
    #[test]
    fn quarantined_report_drops_location_marks_worker_and_queues_repair() {
        use crate::master::replication::master_replication_manager::MasterReplicationManager;

        let fs = test_fs("quarantined-report");
        let block_id = replication_file(&fs, "/quarantined-report.log");
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();
        // The master had already asked 200 to delete it.
        fs.worker_manager.write().remove_block(200, block_id);

        let mut conf = ClusterConf::format();
        conf.master.block_replication_enabled = true;
        let rt = Arc::new(curvine_runtime::runtime::AsyncRuntime::single());
        let manager = MasterReplicationManager::new(&fs, &conf, &rt, &fs.worker_manager).unwrap();
        let handler = Some(MasterReplicationHandler::new(manager.clone()));
        let report = BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 200,
            full_report: false,
            total_len: 0,
            blocks: vec![BlockReportInfo::with_quarantined(
                block_id,
                StorageType::SpdkDisk,
                0,
            )],
        };

        let result = fs.block_report(report, handler).unwrap();
        assert_eq!(result.quarantined_blocks, vec![block_id]);
        assert!(result.delete_blocks.is_empty(), "the file is live");
        assert!(result.corrupt_blocks.is_empty());
        assert!(
            manager.has_pending_repair(block_id),
            "repair must be queued"
        );

        let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        assert_eq!(
            locations.iter().map(|l| l.worker_id).collect::<Vec<_>>(),
            vec![100],
            "the quarantined worker is no longer a location"
        );
        let wm = fs.worker_manager.read();
        assert_eq!(wm.quarantined_workers(block_id), vec![200]);
        assert_eq!(wm.quarantined_blocks(), vec![(block_id, vec![200])]);
        drop(wm);
        let cmds = fs.worker_manager.write().block_map.handle_heartbeat(200);
        let pending: Vec<i64> = cmds
            .into_iter()
            .flat_map(|cmd| match cmd {
                WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
            })
            .collect();
        assert!(
            pending.is_empty(),
            "the delete must not be re-sent while quarantined: {pending:?}"
        );

        // Same report again: marker already set, nothing re-queued.
        manager.clear_pending_repair_for_test(block_id);
        let result = fs
            .block_report(
                BlockReportList {
                    report_id: 0,
                    cluster_id: "curvine".into(),
                    worker_id: 200,
                    full_report: false,
                    total_len: 0,
                    batch_index: None,
                    blocks: vec![BlockReportInfo::with_quarantined(
                        block_id,
                        StorageType::SpdkDisk,
                        0,
                    )],
                },
                Some(MasterReplicationHandler::new(manager.clone())),
            )
            .unwrap();
        assert!(
            result.quarantined_blocks.is_empty(),
            "an already-marked quarantine must not be reported as new"
        );
        assert!(
            !manager.has_pending_repair(block_id),
            "repair must not be re-queued for an existing marker"
        );
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![200]
        );
    }

    /// Same on a follower: the mirrored view drops the quarantined worker.
    #[test]
    fn passive_quarantined_report_drops_location() {
        let mut fs = test_fs("passive-quarantined-drops-location");
        let block_id = replication_file(&fs, "/passive-quarantined.log");
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();

        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        for status in [HeartbeatStatus::Start, HeartbeatStatus::Running] {
            fs.observe_passive_worker_heartbeat(status, 200);
            fs.worker_manager
                .write()
                .heartbeat_passive(
                    &cluster_id,
                    status,
                    WorkerAddress {
                        worker_id: 200,
                        hostname: "worker-200".to_string(),
                        ..Default::default()
                    },
                    1,
                    "worker-session-200".to_string(),
                    TransferWorkerCapabilities::default(),
                    String::new(),
                    0,
                    vec![],
                    None,
                )
                .unwrap();
        }

        // The resync full report is the path that carries Quarantined.
        fs.passive_block_report(
            BlockReportList {
                cluster_id,
                worker_id: 200,
                full_report: true,
                total_len: 1,
                report_id: 10,
                batch_index: Some(0),
                blocks: vec![BlockReportInfo::with_quarantined(
                    block_id,
                    StorageType::SpdkDisk,
                    0,
                )],
            },
            Some("worker-session-200"),
        )
        .unwrap();
        wait_for_follower_reconcile(&fs, 200);

        let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        assert_eq!(
            locations.iter().map(|l| l.worker_id).collect::<Vec<_>>(),
            vec![100]
        );
        assert_eq!(fs.follower_block_report_state.deferred_len(), 0);
    }

    /// A follower accepts an incremental Quarantined report once the worker
    /// has completed its full report, and drops the location.
    #[test]
    fn passive_incremental_quarantined_report_drops_location() {
        let mut fs = test_fs("passive-incremental-quarantined");
        let block_id = replication_file(&fs, "/passive-incremental-quarantined.log");
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();

        let mut conf = (*fs.conf).clone();
        conf.follower_worker_state_enabled = true;
        fs.conf = Arc::new(conf);
        use_current_follower_view(&mut fs);
        let cluster_id = fs.worker_manager.read().cluster_id.clone();
        for status in [HeartbeatStatus::Start, HeartbeatStatus::Running] {
            fs.observe_passive_worker_heartbeat(status, 200);
            fs.worker_manager
                .write()
                .heartbeat_passive(
                    &cluster_id,
                    status,
                    WorkerAddress {
                        worker_id: 200,
                        hostname: "worker-200".to_string(),
                        ..Default::default()
                    },
                    1,
                    "worker-session-200".to_string(),
                    TransferWorkerCapabilities::default(),
                    String::new(),
                    0,
                    vec![],
                    None,
                )
                .unwrap();
        }
        let report =
            |full_report: bool, report_id: u64, blocks: Vec<BlockReportInfo>| BlockReportList {
                cluster_id: cluster_id.clone(),
                worker_id: 200,
                full_report,
                total_len: 1,
                report_id,
                batch_index: full_report.then_some(0),
                blocks,
            };

        // The resync full report the follower demands before incrementals.
        fs.passive_block_report(
            report(
                true,
                10,
                vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Finalized,
                    StorageType::SpdkDisk,
                    0,
                )],
            ),
            Some("worker-session-200"),
        )
        .unwrap();
        wait_for_follower_reconcile(&fs, 200);
        let ids = |fs: &MasterFilesystem| {
            let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
            locations.iter().map(|l| l.worker_id).collect::<Vec<_>>()
        };
        assert_eq!(ids(&fs), vec![100, 200]);

        fs.passive_block_report(
            report(
                false,
                0,
                vec![BlockReportInfo::with_quarantined(
                    block_id,
                    StorageType::SpdkDisk,
                    0,
                )],
            ),
            Some("worker-session-200"),
        )
        .unwrap();
        wait_for_follower_reconcile(&fs, 200);

        assert_eq!(ids(&fs), vec![100]);
        assert_eq!(fs.follower_block_report_state.deferred_len(), 0);
    }

    /// Deleted/live reports and worker loss clear the marker.
    #[test]
    fn quarantine_marker_is_released_by_later_reports_and_worker_loss() {
        let fs = test_fs("quarantine-release");
        let block_id = replication_file(&fs, "/quarantine-release.log");
        let report = |worker_id, info: BlockReportInfo| BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id,
            full_report: false,
            total_len: 0,
            blocks: vec![info],
        };
        let quarantined = || BlockReportInfo::with_quarantined(block_id, StorageType::SpdkDisk, 0);

        fs.block_report(report(200, quarantined()), None).unwrap();
        fs.block_report(report(300, quarantined()), None).unwrap();
        let mut workers = fs.worker_manager.read().quarantined_workers(block_id);
        workers.sort_unstable();
        assert_eq!(workers, vec![200, 300]);

        // 200 released and deleted its extent.
        fs.block_report(
            report(200, BlockReportInfo::with_deleted(block_id, 0)),
            None,
        )
        .unwrap();
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![300]
        );

        // 300 is lost: its locations and markers go.
        fs.delete_locations(300).unwrap();
        assert!(fs
            .worker_manager
            .read()
            .quarantined_workers(block_id)
            .is_empty());
        assert!(fs.worker_manager.read().quarantined_blocks().is_empty());

        // Worker loss with another marker still present: only the lost
        // worker's marker goes (a clear of the whole map would not pass).
        fs.block_report(report(200, quarantined()), None).unwrap();
        fs.block_report(report(300, quarantined()), None).unwrap();
        fs.delete_locations(200).unwrap();
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![300],
            "the surviving worker's marker is kept"
        );
        fs.delete_locations(300).unwrap();
        assert!(fs.worker_manager.read().quarantined_blocks().is_empty());

        // A live Finalized report also supersedes a marker.
        fs.block_report(report(200, quarantined()), None).unwrap();
        fs.block_report(
            report(
                200,
                BlockReportInfo::new(block_id, BlockReportStatus::Finalized, StorageType::Disk, 0),
            ),
            None,
        )
        .unwrap();
        assert!(fs
            .worker_manager
            .read()
            .quarantined_workers(block_id)
            .is_empty());
        let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        assert!(locations.iter().any(|l| l.worker_id == 200));
    }

    /// File gone: delete queued, no marker, no repair.
    #[test]
    fn quarantined_report_for_deleted_inode_schedules_delete_not_repair() {
        use crate::master::replication::master_replication_manager::MasterReplicationManager;

        let fs = test_fs("quarantined-deleted-inode");
        let block_id = replication_file(&fs, "/quarantined-deleted-inode.log");
        fs.delete("/quarantined-deleted-inode.log", false).unwrap();
        assert!(matches!(
            fs.block_inode_state(block_id).unwrap(),
            BlockInodeState::Missing
        ));

        let mut conf = ClusterConf::format();
        conf.master.block_replication_enabled = true;
        let rt = Arc::new(curvine_runtime::runtime::AsyncRuntime::single());
        let manager = MasterReplicationManager::new(&fs, &conf, &rt, &fs.worker_manager).unwrap();
        let result = fs
            .block_report(
                BlockReportList {
                    report_id: 0,
                    cluster_id: "curvine".into(),
                    worker_id: 200,
                    full_report: true,
                    total_len: 1,
                    batch_index: None,
                    blocks: vec![BlockReportInfo::with_quarantined(
                        block_id,
                        StorageType::SpdkDisk,
                        0,
                    )],
                },
                Some(MasterReplicationHandler::new(manager.clone())),
            )
            .unwrap();

        assert!(result.quarantined_blocks.is_empty());
        assert_eq!(result.delete_blocks, vec![block_id]);
        assert!(
            !manager.has_pending_repair(block_id),
            "no repair for a dead file"
        );
        assert!(fs
            .worker_manager
            .read()
            .quarantined_workers(block_id)
            .is_empty());
        let cmds = fs.worker_manager.write().block_map.handle_heartbeat(200);
        let pending: Vec<i64> = cmds
            .into_iter()
            .flat_map(|cmd| match cmd {
                WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
            })
            .collect();
        assert_eq!(pending, vec![block_id], "the worker must be told to delete");
    }

    /// A delete that lands between the report's inode check and its marker
    /// set: the re-check under the fs_dir guard sees the dead inode, so no
    /// marker is set and the delete the delete-path queued is re-issued.
    #[test]
    fn quarantined_report_racing_a_delete_queues_delete_and_sets_no_marker() {
        let fs = Arc::new(test_fs("quarantined-delete-race"));
        let path = "/quarantined-delete-race.log";
        let block_id = replication_file(&fs, path);
        // 200 is a location so the delete path queues its DeleteBlock.
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();

        let (release, gate) = mpsc::channel();
        *fs.block_report_apply_gate.lock() = Some(gate);
        let fs_a = fs.clone();
        let report = std::thread::spawn(move || {
            fs_a.block_report(
                BlockReportList {
                    report_id: 0,
                    batch_index: None,
                    cluster_id: "curvine".into(),
                    worker_id: 200,
                    full_report: false,
                    total_len: 0,
                    blocks: vec![BlockReportInfo::with_quarantined(
                        block_id,
                        StorageType::SpdkDisk,
                        0,
                    )],
                },
                None,
            )
            .unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while fs.block_report_apply_gate.lock().is_some() {
            assert!(Instant::now() < deadline, "report never reached the gate");
            std::thread::yield_now();
        }

        // The inode check saw a live file; now the file goes and remove_blocks runs.
        fs.delete(path, false).unwrap();
        assert!(fs
            .worker_manager
            .read()
            .quarantined_workers(block_id)
            .is_empty());

        release.send(()).unwrap();
        let result = report.join().unwrap();

        assert!(
            fs.worker_manager
                .read()
                .quarantined_workers(block_id)
                .is_empty(),
            "no marker for a dead block"
        );
        assert!(result.quarantined_blocks.is_empty(), "nothing to repair");
        assert!(
            result.delete_blocks.contains(&block_id),
            "the response tells the worker to delete"
        );
        let cmds = fs.worker_manager.write().block_map.handle_heartbeat(200);
        let pending: Vec<i64> = cmds
            .into_iter()
            .flat_map(|cmd| match cmd {
                WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
            })
            .collect();
        assert_eq!(
            pending,
            vec![block_id],
            "the queued delete survives the report"
        );
    }

    /// A worker expires and rejoins (same id) while its lost-worker cleanup
    /// runs: the rejoin's Quarantined report must not have its marker erased
    /// by the cleanup's marker clear.
    #[test]
    fn lost_worker_cleanup_does_not_erase_a_rejoining_workers_marker() {
        let fs = Arc::new(test_fs("lost-worker-rejoin-marker"));
        let block_id = replication_file(&fs, "/lost-worker-rejoin-marker.log");
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();
        fs.worker_manager.write().quarantine_block(200, block_id);

        // Cleanup parks after deleting 200's locations (and, with the fix,
        // after clearing its markers), still inside fs_dir.write().
        let (release, gate) = mpsc::channel();
        *fs.lost_worker_cleanup_gate.lock() = Some(gate);
        let fs_a = fs.clone();
        let cleanup = std::thread::spawn(move || fs_a.delete_locations(200).unwrap());
        let deadline = Instant::now() + Duration::from_secs(5);
        while fs.lost_worker_cleanup_gate.lock().is_some() {
            assert!(Instant::now() < deadline, "cleanup never reached the gate");
            std::thread::yield_now();
        }

        // The rejoined worker reports the block Quarantined; this blocks on
        // fs_dir until the cleanup releases it.
        let fs_b = fs.clone();
        let report = std::thread::spawn(move || {
            fs_b.block_report(
                BlockReportList {
                    report_id: 0,
                    batch_index: None,
                    cluster_id: "curvine".into(),
                    worker_id: 200,
                    full_report: false,
                    total_len: 0,
                    blocks: vec![BlockReportInfo::with_quarantined(
                        block_id,
                        StorageType::SpdkDisk,
                        0,
                    )],
                },
                None,
            )
            .unwrap()
        });
        std::thread::sleep(Duration::from_millis(50));
        release.send(()).unwrap();
        let cleanup = cleanup.join().unwrap();
        report.join().unwrap();

        assert_eq!(cleanup.removed_block_ids, vec![block_id]);
        let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        assert_eq!(
            locations.iter().map(|l| l.worker_id).collect::<Vec<_>>(),
            vec![100]
        );
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![200],
            "the rejoin's marker survives the lost-worker cleanup"
        );
    }

    /// Quarantine of the sole replica while the file is open for write: the
    /// cache copy is unreadable, but the write already detached UFS, so
    /// invalidate_lost_cache_files must leave the file alone.
    #[test]
    fn quarantined_report_does_not_invalidate_cache_file_under_write() {
        let fs = test_fs("quarantined-cache-under-write");
        let path = "/quarantined-cache-under-write.log";
        let block_id = replication_file(&fs, path);
        let mut commit = CommitBlock::from(&LocatedBlock::default());
        commit.block_id = block_id;
        commit.block_len = 0;
        commit.locations = vec![BlockLocation::with_id(100)];
        fs.complete_file(path, None, 0, vec![commit], "", false, None)
            .unwrap();

        // Finish as a loaded cache copy: ttl_action Delete + ufs_mtime -> Both.
        fs.set_attr(
            path,
            SetAttrOptsBuilder::new()
                .ttl_action(TtlAction::Delete)
                .ufs_mtime(1_000)
                .build(),
        )
        .unwrap();
        assert!(fs.file_status(path).unwrap().storage_policy.both_exists());

        // Reopen for write: UFS is detached first.
        fs.open_file(
            path,
            CreateFileOptsBuilder::new().build(),
            OpenFlags::new_append(),
        )
        .unwrap();
        let status = fs.file_status(path).unwrap();
        assert!(!status.storage_policy.both_exists(), "write detaches UFS");

        // Quarantine the sole location: the cache copy is now unreadable, so
        // only the write-detached state keeps invalidate_lost_cache_files away.
        let result = fs
            .block_report(
                BlockReportList {
                    report_id: 0,
                    batch_index: None,
                    cluster_id: "curvine".into(),
                    worker_id: 100,
                    full_report: false,
                    total_len: 0,
                    blocks: vec![BlockReportInfo::with_quarantined(
                        block_id,
                        StorageType::SpdkDisk,
                        0,
                    )],
                },
                None,
            )
            .unwrap();

        assert_eq!(
            result.quarantined_blocks,
            vec![block_id],
            "100 was a location"
        );
        let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        assert!(locations.is_empty(), "the sole replica is dropped");
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![100]
        );
        let after = fs.file_status(path).unwrap();
        assert_eq!(after.id, status.id, "inode untouched");
        assert_eq!(
            after.storage_policy.state, status.storage_policy.state,
            "a file under write is not invalidated when its last replica goes"
        );
        assert_eq!(
            after.storage_policy.ttl_action,
            status.storage_policy.ttl_action
        );
    }

    /// A full-report snapshot taken before the quarantine lists the block as
    /// Writing. The incremental Quarantined report must invalidate that round,
    /// or its remaining batches would re-add the location just dropped.
    #[test]
    fn incremental_quarantined_report_invalidates_in_flight_full_report() {
        let fs = test_fs("quarantined-invalidates-full-report");
        let block_id = replication_file(&fs, "/quarantined-invalidates-full-report.log");
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();
        let other_block = block_id + 1;
        let report =
            |full_report: bool, total_len: u64, blocks: Vec<BlockReportInfo>| BlockReportList {
                report_id: 7,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 200,
                full_report,
                total_len,
                blocks,
            };

        // Batch 1 of 2: snapshot still shows the block as Writing.
        fs.block_report(
            report(
                true,
                2,
                vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Writing,
                    StorageType::SpdkDisk,
                    0,
                )],
            ),
            None,
        )
        .unwrap();
        assert_eq!(fs.full_report_open_sessions(), 1);

        // The block is quarantined in between.
        fs.block_report(
            report(
                false,
                0,
                vec![BlockReportInfo::with_quarantined(
                    block_id,
                    StorageType::SpdkDisk,
                    0,
                )],
            ),
            None,
        )
        .unwrap();
        assert_eq!(
            fs.full_report_open_sessions(),
            0,
            "the stale round must be dropped"
        );

        // Batch 2 of 2 of the stale round: the round cannot complete.
        fs.block_report(
            report(
                true,
                2,
                vec![BlockReportInfo::new(
                    other_block,
                    BlockReportStatus::Finalized,
                    StorageType::SpdkDisk,
                    0,
                )],
            ),
            None,
        )
        .unwrap();
        assert_eq!(fs.full_report_completed_round(200), None);

        let locations = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        assert_eq!(
            locations.iter().map(|l| l.worker_id).collect::<Vec<_>>(),
            vec![100],
            "the stale Writing entry must not re-add the quarantined worker"
        );
    }

    fn quarantine_on(fs: &MasterFilesystem, worker_id: u32, block_id: i64) {
        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id,
                full_report: false,
                total_len: 0,
                blocks: vec![BlockReportInfo::with_quarantined(
                    block_id,
                    StorageType::SpdkDisk,
                    0,
                )],
            },
            None,
        )
        .unwrap();
    }

    fn location_ids(fs: &MasterFilesystem, block_id: i64) -> Vec<u32> {
        let mut ids: Vec<u32> = fs
            .fs_dir
            .read()
            .get_block_locations(block_id)
            .unwrap()
            .iter()
            .map(|l| l.worker_id)
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Deleting the file clears the marker and tells the quarantined worker.
    #[test]
    fn file_delete_clears_quarantine_marker_and_tells_quarantined_worker() {
        let fs = test_fs("quarantine-file-delete");
        let block_id = replication_file(&fs, "/quarantine-file-delete.log");
        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 200,
                full_report: false,
                total_len: 0,
                blocks: vec![BlockReportInfo::with_quarantined(
                    block_id,
                    StorageType::SpdkDisk,
                    0,
                )],
            },
            None,
        )
        .unwrap();
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![200]
        );
        let pending = |worker_id: u32| -> Vec<i64> {
            fs.worker_manager
                .write()
                .block_map
                .handle_heartbeat(worker_id)
                .into_iter()
                .flat_map(|cmd| match cmd {
                    WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
                })
                .collect()
        };
        assert!(pending(200).is_empty());

        fs.delete("/quarantine-file-delete.log", false).unwrap();

        assert!(fs.worker_manager.read().quarantined_blocks().is_empty());
        assert_eq!(pending(100), vec![block_id], "the location is told");
        assert_eq!(
            pending(200),
            vec![block_id],
            "the quarantined worker is told too, even though it is not a location"
        );
    }

    /// Zero locations left: deleting the file must still reach the quarantined worker.
    #[test]
    fn file_delete_clears_marker_of_block_with_no_location_left() {
        let fs = test_fs("quarantine-zero-location-delete");
        let path = "/quarantine-zero-location-delete.log";
        let block_id = replication_file(&fs, path);
        // Commit so locations come from the store, as in production.
        let mut commit = CommitBlock::from(&LocatedBlock::default());
        commit.block_id = block_id;
        commit.block_len = 0;
        commit.locations = vec![BlockLocation::with_id(100)];
        fs.complete_file(path, None, 0, vec![commit], "", false, None)
            .unwrap();
        // Make 200 the only location, then quarantine it: zero locations.
        {
            let mut fs_dir = fs.fs_dir.write();
            fs_dir
                .block_report(vec![
                    (false, block_id, BlockLocation::with_id(100)),
                    (true, block_id, BlockLocation::with_id(200)),
                ])
                .unwrap();
        }
        quarantine_on(&fs, 200, block_id);
        assert!(location_ids(&fs, block_id).is_empty());
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![200]
        );

        fs.delete(path, false).unwrap();

        assert!(
            fs.worker_manager.read().quarantined_blocks().is_empty(),
            "the marker must go with the inode even with no location left"
        );
        let pending: Vec<i64> = fs
            .worker_manager
            .write()
            .block_map
            .handle_heartbeat(200)
            .into_iter()
            .flat_map(|cmd| match cmd {
                WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
            })
            .collect();
        assert_eq!(pending, vec![block_id], "the quarantined worker is told");
    }

    /// Full report omitting the block prunes that worker's marker; stale generation prunes nothing.
    #[test]
    fn full_report_reconcile_prunes_unreported_quarantine_markers() {
        let fs = test_fs("quarantine-full-report-prune");
        let block_id = replication_file(&fs, "/quarantine-full-report-prune.log");
        let quarantined = |worker_id| BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id,
            full_report: false,
            total_len: 0,
            blocks: vec![BlockReportInfo::with_quarantined(
                block_id,
                StorageType::SpdkDisk,
                0,
            )],
        };
        fs.block_report(quarantined(200), None).unwrap();
        fs.block_report(quarantined(300), None).unwrap();

        let seed = |worker_id: u32, generation: u64| {
            fs.full_block_reconciles.lock().insert(
                worker_id,
                FullBlockReconcileState {
                    running: true,
                    generation,
                    pending: None,
                },
            );
        };

        // Stale generation: nothing pruned.
        seed(200, 2);
        fs.reconcile_full_block_report(200, 1, HashSet::new())
            .unwrap();
        let mut workers = fs.worker_manager.read().quarantined_workers(block_id);
        workers.sort_unstable();
        assert_eq!(workers, vec![200, 300]);

        // Current generation, block not reported: 200's marker goes, 300's stays.
        fs.reconcile_full_block_report(200, 2, HashSet::new())
            .unwrap();
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![300]
        );

        // Still reported: kept.
        seed(300, 1);
        fs.reconcile_full_block_report(300, 1, HashSet::from([block_id]))
            .unwrap();
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![300]
        );
    }

    /// A full report through `block_report` that omits the quarantined block
    /// prunes the marker via the submitted reconcile job.
    #[test]
    fn full_block_report_through_block_report_prunes_unreported_quarantine_marker() {
        let fs = test_fs("quarantine-full-report-e2e");
        let quarantined_id = replication_file(&fs, "/quarantine-full-report-e2e-a.log");
        let kept_id = replication_file(&fs, "/quarantine-full-report-e2e-b.log");
        fs.fs_dir
            .write()
            .add_block_location(kept_id, BlockLocation::with_id(200))
            .unwrap();

        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 200,
                full_report: false,
                total_len: 0,
                blocks: vec![BlockReportInfo::with_quarantined(
                    quarantined_id,
                    StorageType::SpdkDisk,
                    0,
                )],
            },
            None,
        )
        .unwrap();
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(quarantined_id),
            vec![200]
        );

        // 200's full report no longer lists the block.
        fs.block_report(
            BlockReportList {
                report_id: 1,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 200,
                full_report: true,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    kept_id,
                    BlockReportStatus::Finalized,
                    StorageType::SpdkDisk,
                    0,
                )],
            },
            None,
        )
        .unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while fs.full_block_reconciles.lock().contains_key(&200) {
            assert!(
                std::time::Instant::now() < deadline,
                "full block report reconcile for worker 200 timed out"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            fs.worker_manager
                .read()
                .quarantined_workers(quarantined_id)
                .is_empty(),
            "the full report omitting the block must prune 200's marker"
        );
        assert_eq!(location_ids(&fs, kept_id), vec![100, 200]);
    }

    /// Incremental Quarantined invalidates a pending reconcile that would prune the new marker.
    #[test]
    fn quarantined_report_invalidates_pending_full_report_reconcile() {
        let fs = test_fs("quarantine-invalidates-reconcile");
        let block_id = replication_file(&fs, "/quarantine-invalidates-reconcile.log");
        fs.full_block_reconciles.lock().insert(
            200,
            FullBlockReconcileState {
                running: true,
                generation: 1,
                pending: None,
            },
        );
        assert!(fs.is_full_block_reconcile_current(200, 1));

        quarantine_on(&fs, 200, block_id);

        assert!(
            !fs.is_full_block_reconcile_current(200, 1),
            "the Quarantined report must bump the reconcile generation"
        );
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![200]
        );
    }

    /// Parks a reconcile for worker 200 (generation 1) at the gate; returns the
    /// release handle and the reconcile thread.
    fn park_reconcile_at_gate(
        fs: &Arc<MasterFilesystem>,
        reported: HashSet<i64>,
    ) -> (mpsc::Sender<()>, std::thread::JoinHandle<Vec<i64>>) {
        fs.full_block_reconciles.lock().insert(
            200,
            FullBlockReconcileState {
                running: true,
                generation: 1,
                pending: None,
            },
        );
        let (release, gate) = mpsc::channel();
        *fs.reconcile_prune_gate.lock() = Some(gate);
        let fs_a = fs.clone();
        let reconcile =
            std::thread::spawn(move || fs_a.reconcile_full_block_report(200, 1, reported).unwrap());
        let deadline = Instant::now() + Duration::from_secs(5);
        while fs.reconcile_prune_gate.lock().is_some() {
            assert!(
                Instant::now() < deadline,
                "reconcile never reached the gate"
            );
            std::thread::yield_now();
        }
        (release, reconcile)
    }

    /// Generation check and marker prune are one critical section: a
    /// Quarantined report parked between them must keep its marker.
    #[test]
    fn quarantined_report_cannot_slip_between_reconcile_check_and_prune() {
        let fs = Arc::new(test_fs("quarantine-reconcile-race"));
        let block_id = replication_file(&fs, "/quarantine-reconcile-race.log");
        let (release, reconcile) = park_reconcile_at_gate(&fs, HashSet::new());

        // The report arrives in the gap.
        let fs_b = fs.clone();
        let report = std::thread::spawn(move || quarantine_on(&fs_b, 200, block_id));
        std::thread::sleep(Duration::from_millis(50));
        let marked_early = !fs
            .worker_manager
            .read()
            .quarantined_workers(block_id)
            .is_empty();

        release.send(()).unwrap();
        reconcile.join().unwrap();
        report.join().unwrap();

        assert!(
            !marked_early,
            "the report must wait for the reconcile's generation lock"
        );
        assert_eq!(
            fs.worker_manager.read().quarantined_workers(block_id),
            vec![200],
            "the marker is set after the prune and survives"
        );
        assert!(!fs.is_full_block_reconcile_current(200, 1));
    }

    /// Generation check and location apply are one critical section, as on
    /// main before the prune was added: a Finalized report parked between
    /// them cannot re-add a location that the stale batch then removes.
    #[test]
    fn finalized_report_cannot_slip_between_reconcile_check_and_location_apply() {
        let fs = Arc::new(test_fs("reconcile-location-race"));
        let block_id = replication_file(&fs, "/reconcile-location-race.log");
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(200))
            .unwrap();
        assert_eq!(location_ids(&fs, block_id), vec![100, 200]);
        // 200 holds the block but its full report omits it: the batch removes (block, 200).
        let (release, reconcile) = park_reconcile_at_gate(&fs, HashSet::new());

        let fs_b = fs.clone();
        let report = std::thread::spawn(move || {
            fs_b.block_report(
                BlockReportList {
                    report_id: 0,
                    batch_index: None,
                    cluster_id: "curvine".into(),
                    worker_id: 200,
                    full_report: false,
                    total_len: 0,
                    blocks: vec![BlockReportInfo::new(
                        block_id,
                        BlockReportStatus::Finalized,
                        StorageType::SpdkDisk,
                        0,
                    )],
                },
                None,
            )
            .unwrap();
        });
        std::thread::sleep(Duration::from_millis(50));
        // Lock-free probe: the report waits on the generation lock, so it has
        // not applied and 200 is still a location.
        assert!(
            !report.is_finished(),
            "the report must wait for the reconcile's generation lock"
        );
        assert_eq!(location_ids(&fs, block_id), vec![100, 200]);

        release.send(()).unwrap();
        let stale = reconcile.join().unwrap();
        report.join().unwrap();

        assert_eq!(
            stale,
            vec![block_id],
            "the reconcile removed the stale location"
        );
        assert!(
            !fs.is_full_block_reconcile_current(200, 1),
            "then the report bumped the generation"
        );
        assert_eq!(
            location_ids(&fs, block_id),
            vec![100, 200],
            "the Finalized report re-added the location after the apply"
        );
    }

    #[test]
    fn replication_location_update_rechecks_live_count_and_preserves_existing_locations() {
        let fs = test_fs("replication-location-guard");
        let block_id = replication_file(&fs, "/replication-location-guard.log");
        let mut fs_dir = fs.fs_dir.write();
        let add = |fs_dir: &mut FsDir, id| {
            fs_dir
                .add_replication_location_if_needed(
                    block_id,
                    BlockLocation::with_id(id),
                    &fs.worker_manager.read(),
                )
                .unwrap()
        };

        assert!(add(&mut fs_dir, 200));
        assert!(!add(&mut fs_dir, 300)); // Already two Live replicas.
        let original = fs_dir.replication_block_state(block_id).unwrap().unwrap();
        assert!(!original.needs_replica(&fs.worker_manager.read()));

        // A Worker changes state after the locations were loaded. It remains
        // in the block index but no longer satisfies the replica count.
        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&200)
            .unwrap()
            .status = WorkerStatus::Decommission;
        assert!(original.needs_replica(&fs.worker_manager.read()));
        assert!(
            !fs_dir
                .add_replication_location_if_needed(
                    block_id,
                    BlockLocation::new(100, StorageType::Ssd),
                    &fs.worker_manager.read()
                )
                .unwrap(),
            "reject an existing target even when the block needs repair"
        );

        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&300)
            .unwrap()
            .status = WorkerStatus::Decommission;
        let before_rejected_target = fs_dir.replication_block_state(block_id).unwrap().unwrap();
        assert!(!add(&mut fs_dir, 300));
        let after_rejected_target = fs_dir.replication_block_state(block_id).unwrap().unwrap();
        assert_eq!(
            after_rejected_target
                .locations
                .iter()
                .map(|loc| (loc.worker_id, loc.storage_type))
                .collect::<Vec<_>>(),
            before_rejected_target
                .locations
                .iter()
                .map(|loc| (loc.worker_id, loc.storage_type))
                .collect::<Vec<_>>(),
            "an ineligible target must not mutate block locations"
        );
        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&300)
            .unwrap()
            .status = WorkerStatus::Live;
        assert!(add(&mut fs_dir, 300));

        let state = fs_dir.replication_block_state(block_id).unwrap().unwrap();
        assert_eq!(state.replicas, 2);
        assert!(!state.needs_replica(&fs.worker_manager.read()));
        assert_eq!(
            state
                .locations
                .iter()
                .map(|loc| loc.worker_id)
                .collect::<Vec<_>>(),
            [100, 200, 300]
        );
        assert_eq!(
            state.locations[0].storage_type,
            original.locations[0].storage_type
        );
    }

    #[test]
    fn resolve_file_inode_missing_inode_id_returns_file_not_found() {
        let fs = test_fs("missing-inode-id");
        let sync_fs_dir = fs.fs_dir();
        let fs_dir = sync_fs_dir.read();
        let missing_id = 9_999_999_i64;
        let err = MasterFilesystem::resolve_file_inode(&fs_dir, "/missing", Some(missing_id))
            .unwrap_err();

        assert_file_not_found_roundtrip(&err);
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("inode_id={}", missing_id)),
            "expected inode_id in error context, got: {}",
            msg
        );
    }

    #[test]
    fn resolve_file_inode_unresolved_path_returns_file_not_found() {
        let fs = test_fs("unresolved-path");
        let sync_fs_dir = fs.fs_dir();
        let fs_dir = sync_fs_dir.read();
        let path = "/does/not/exist";
        let err = MasterFilesystem::resolve_file_inode(&fs_dir, path, None).unwrap_err();

        assert_file_not_found_roundtrip(&err);
        assert!(
            err.to_string().contains(path),
            "expected path in error, got: {}",
            err
        );
    }

    #[test]
    fn get_inode_path_follows_parent_links() {
        let fs = test_fs("get-inode-path");
        let status = fs.create("/dir/file.log", true).unwrap();
        let sync_fs_dir = fs.fs_dir();
        let fs_dir = sync_fs_dir.read();
        assert_eq!(fs_dir.get_inode_path(status.id).unwrap(), "/dir/file.log");
    }

    #[test]
    fn get_inode_path_after_rename_returns_new_path() {
        let fs = test_fs("get-inode-path-rename");
        let status = fs.create("/dir/old.log", true).unwrap();
        fs.rename("/dir/old.log", "/dir/new.log", RenameFlags::empty())
            .unwrap();

        let sync_fs_dir = fs.fs_dir();
        let fs_dir = sync_fs_dir.read();
        assert_eq!(fs_dir.get_inode_path(status.id).unwrap(), "/dir/new.log");
    }

    fn export_chain_paths(chain: &[FileStatus]) -> Vec<String> {
        chain.iter().map(|status| status.path.clone()).collect()
    }

    fn assert_expired(err: &FsError) {
        assert!(
            matches!(err.kind(), ErrorKind::Expired),
            "expected Expired (the export's stale verdict), got {:?}: {}",
            err.kind(),
            err
        );
        // The verdict must survive the RPC encode/decode the daemon answers with.
        assert!(
            matches!(FsError::decode(err.encode()).kind(), ErrorKind::Expired),
            "Expired collapsed on the wire: {}",
            err
        );
    }

    #[test]
    fn resolve_export_inode_returns_the_chain_from_the_scope_root() {
        let fs = test_fs("export-resolve-live-file");
        let scope = fs.mkdir("/data", true).unwrap();
        fs.mkdir("/data/projects", true).unwrap();
        let file = fs.create("/data/projects/a.log", true).unwrap();

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();

        assert_eq!(
            export_chain_paths(&chain),
            vec!["/data", "/data/projects", "/data/projects/a.log"]
        );
        assert_eq!(chain[0].id, scope.id);
        assert_eq!(chain[2].id, file.id);
        assert_eq!(chain[2].name, "a.log");
        assert!(chain[0].is_dir && chain[1].is_dir);
        assert!(!chain[2].is_dir);
    }

    #[test]
    fn resolve_export_inode_resolves_the_scope_inode_itself() {
        let fs = test_fs("export-resolve-scope-self");
        let scope = fs.mkdir("/data", true).unwrap();
        fs.create("/data/f.log", true).unwrap();

        let chain = fs
            .resolve_export_inode(scope.id, Some(scope.id), Some("/data"))
            .unwrap();

        assert_eq!(export_chain_paths(&chain), vec!["/data"]);
        assert_eq!(chain[0].id, scope.id);
        assert!(chain[0].is_dir);
    }

    #[test]
    fn resolve_export_inode_follows_a_cross_directory_rename() {
        let fs = test_fs("export-resolve-rename");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/old.log", true).unwrap();
        fs.mkdir("/data/sub", true).unwrap();
        fs.rename("/data/old.log", "/data/sub/old.log", RenameFlags::empty())
            .unwrap();

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();

        // The handle names the inode, so it follows the inode to its new path
        // instead of echoing the path the handle was minted from.
        assert_eq!(
            export_chain_paths(&chain),
            vec!["/data", "/data/sub", "/data/sub/old.log"]
        );
        assert_eq!(chain.last().unwrap().id, file.id);
    }

    #[test]
    fn resolve_export_inode_returns_the_canonical_name_of_a_live_hard_link() {
        let fs = test_fs("export-resolve-hardlink");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();

        assert_eq!(
            export_chain_paths(&chain),
            vec!["/data", "/data/a.log"],
            "both names share one inode; the canonical edge is the recoverable one"
        );
        assert_eq!(chain.last().unwrap().nlink, 2);
    }

    #[test]
    fn resolve_export_inode_names_an_inode_through_a_surviving_hard_link() {
        // The canonical name is unlinked, so the inode's own recorded edge no
        // longer proves anything; the surviving alias is the live name a file
        // handle still has to resolve to.
        let fs = test_fs("export-resolve-hardlink-unlinked");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        fs.delete("/data/a.log", false).unwrap();
        assert!(fs.exists("/data/b.log").unwrap());

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/b.log"]);
        assert_eq!(chain.last().unwrap().nlink, 1);

        // A pinned read follows the same alias and still serves the object.
        let pinned = fs
            .get_block_locations_by_id("/data/b.log", Some(file.id))
            .unwrap();
        assert_eq!(pinned.status.id, file.id);
    }

    #[test]
    fn resolve_export_inode_follows_a_renamed_hard_link_alias() {
        // The canonical name is gone and the surviving alias is renamed by
        // another client: recovery must follow the alias, not its old name.
        let fs = test_fs("export-resolve-hardlink-alias-renamed");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        fs.delete("/data/a.log", false).unwrap();
        fs.rename("/data/b.log", "/data/c.log", RenameFlags::empty())
            .unwrap();

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/c.log"]);
    }

    #[test]
    fn resolve_export_inode_follows_exchanged_hard_link_aliases() {
        // Both files lost their canonical names, so each survives only through a
        // recorded alias. An exchange trades those names, and a record left on the
        // name a file no longer occupies reports a live file as expired.
        let fs = test_fs("export-resolve-hardlink-alias-exchanged");
        let scope = fs.mkdir("/data", true).unwrap();
        let first = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        fs.delete("/data/a.log", false).unwrap();
        let second = fs.create("/data/x.log", true).unwrap();
        fs.link("/data/x.log", "/data/y.log").unwrap();
        fs.delete("/data/x.log", false).unwrap();

        fs.rename("/data/b.log", "/data/y.log", RenameFlags::EXCHANGE)
            .unwrap();

        let first_chain = fs
            .resolve_export_inode(first.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(
            export_chain_paths(&first_chain),
            vec!["/data", "/data/y.log"]
        );
        let second_chain = fs
            .resolve_export_inode(second.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(
            export_chain_paths(&second_chain),
            vec!["/data", "/data/b.log"]
        );
    }

    /// The aliases recorded for `inode_id`, by name.
    fn link_alias_names(fs: &MasterFilesystem, inode_id: i64) -> Vec<String> {
        fs.fs_dir
            .read()
            .link_aliases_of(inode_id)
            .into_iter()
            .map(|(_, name)| name)
            .collect()
    }

    /// The alias map after a restore names only extra links. Single-link files
    /// cost nothing; a file with two extra names has exactly those two.
    #[test]
    fn a_restore_records_aliases_only_for_extra_links() {
        let fs = test_fs("restore-aliases-only-extra-links");
        let data = fs.mkdir("/data", true).unwrap();
        for i in 0..5 {
            fs.create(format!("/data/f{i}.log"), true).unwrap();
        }
        let linked = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        fs.link("/data/a.log", "/data/c.log").unwrap();
        let expected = vec![
            (linked.id, data.id, "b.log".to_string()),
            (linked.id, data.id, "c.log".to_string()),
        ];
        assert_eq!(fs.fs_dir.read().all_link_aliases(), expected);

        fs.restore_from_rocksdb().unwrap();
        assert_eq!(fs.fs_dir.read().all_link_aliases(), expected);
    }

    /// A snapshot restore, the production recovery path, derives the same
    /// alias map that link, unlink, rename and exchange maintained live, and
    /// the resolver still names every file through it.
    #[test]
    fn a_snapshot_restore_derives_the_live_alias_map() {
        let fs = test_fs("snapshot-restore-alias-map");
        let scope = fs.mkdir("/data", true).unwrap();
        fs.mkdir("/data/sub", true).unwrap();
        let files: Vec<(i64, &str)> = [
            // Single-link files, and a file renamed in place: no aliases.
            "/data/plain.log",
            "/data/renamed.log",
            // Extra links, one in another directory.
            "/data/two.log",
            "/data/sub/cross.log",
            // The canonical name removed, the extra link survives.
            "/data/gone.log",
            // An extra link renamed, then the new name removed.
            "/data/moved.log",
            // An extra link moved back onto the removed canonical name.
            "/data/back.log",
            // An extra link exchanged with another file.
            "/data/swap.log",
            "/data/other.log",
        ]
        .into_iter()
        .map(|path| (fs.create(path, true).unwrap().id, path))
        .collect();
        fs.rename(
            "/data/renamed.log",
            "/data/renamed2.log",
            RenameFlags::empty(),
        )
        .unwrap();
        fs.link("/data/two.log", "/data/two-b.log").unwrap();
        fs.link("/data/two.log", "/data/two-c.log").unwrap();
        fs.link("/data/sub/cross.log", "/data/cross-b.log").unwrap();
        fs.link("/data/gone.log", "/data/gone-b.log").unwrap();
        fs.delete("/data/gone.log", false).unwrap();
        fs.link("/data/moved.log", "/data/moved-b.log").unwrap();
        fs.rename(
            "/data/moved-b.log",
            "/data/moved-c.log",
            RenameFlags::empty(),
        )
        .unwrap();
        fs.delete("/data/moved-c.log", false).unwrap();
        fs.link("/data/back.log", "/data/back-b.log").unwrap();
        fs.delete("/data/back.log", false).unwrap();
        fs.rename("/data/back-b.log", "/data/back.log", RenameFlags::empty())
            .unwrap();
        fs.link("/data/swap.log", "/data/swap-b.log").unwrap();
        fs.rename("/data/swap-b.log", "/data/other.log", RenameFlags::EXCHANGE)
            .unwrap();

        let live = fs.fs_dir.read().all_link_aliases();
        let names: Vec<&str> = live.iter().map(|(_, _, name)| name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "two-b.log",
                "two-c.log",
                "cross-b.log",
                "gone-b.log",
                "moved.log",
                "swap.log"
            ]
        );

        let checkpoint = fs.fs_dir.write().create_checkpoint(1).unwrap();
        fs.fs_dir.write().restore(&checkpoint, 0).unwrap();
        assert_eq!(fs.fs_dir.read().all_link_aliases(), live);

        for (id, path) in files {
            let chain = fs
                .resolve_export_inode(id, Some(scope.id), Some("/data"))
                .unwrap_or_else(|e| panic!("{path} must still resolve: {e}"));
            assert!(chain.len() >= 2, "{path}");
        }
    }

    /// Moving an extra link back onto the canonical name that was removed makes
    /// it canonical again, so nothing is left to record as an alias.
    #[test]
    fn a_link_moved_onto_its_former_canonical_name_is_not_an_alias() {
        let fs = test_fs("export-link-back-onto-canonical");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        fs.delete("/data/a.log", false).unwrap();

        fs.rename("/data/b.log", "/data/a.log", RenameFlags::empty())
            .unwrap();
        assert!(link_alias_names(&fs, file.id).is_empty());
        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/a.log"]);
    }

    /// Unlinking an extra link drops its alias. The resolver proves every alias
    /// against the live edge, so a leftover record never misleads it, but the
    /// map would otherwise grow with every link and unlink until a restart.
    #[test]
    fn deleting_an_extra_link_forgets_its_alias() {
        let fs = test_fs("export-forget-deleted-link");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        assert_eq!(link_alias_names(&fs, file.id), vec!["b.log"]);

        fs.delete("/data/b.log", false).unwrap();
        assert!(link_alias_names(&fs, file.id).is_empty());
        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/a.log"]);
    }

    #[test]
    fn resolve_export_inode_follows_the_former_canonical_name_of_a_renamed_link() {
        // Renaming an extra link rewrites the inode record under the new name,
        // so the name that was canonical becomes the extra link. Once the new
        // name is removed, the handle must resolve through that one.
        let fs = test_fs("export-resolve-renamed-link-then-removed");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();

        fs.rename("/data/b.log", "/data/c.log", RenameFlags::empty())
            .unwrap();
        assert_eq!(link_alias_names(&fs, file.id), vec!["a.log"]);
        fs.delete("/data/c.log", false).unwrap();

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/a.log"]);
    }

    #[test]
    fn resolve_export_inode_follows_the_former_canonical_name_of_an_exchanged_link() {
        // The exchange moves the link `b.log` of the first file onto `x.log`, so
        // `x.log` becomes its canonical name and `a.log` its extra link. The
        // second file is canonical at `b.log` and has no alias.
        let fs = test_fs("export-resolve-exchanged-link-then-removed");
        let scope = fs.mkdir("/data", true).unwrap();
        let first = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        let second = fs.create("/data/x.log", true).unwrap();

        fs.rename("/data/b.log", "/data/x.log", RenameFlags::EXCHANGE)
            .unwrap();
        assert_eq!(link_alias_names(&fs, first.id), vec!["a.log"]);
        assert!(link_alias_names(&fs, second.id).is_empty());
        fs.delete("/data/x.log", false).unwrap();

        let first_chain = fs
            .resolve_export_inode(first.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(
            export_chain_paths(&first_chain),
            vec!["/data", "/data/a.log"]
        );
        let second_chain = fs
            .resolve_export_inode(second.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(
            export_chain_paths(&second_chain),
            vec!["/data", "/data/b.log"]
        );
    }

    #[test]
    fn resolve_export_inode_names_a_hard_link_in_another_directory() {
        let fs = test_fs("export-resolve-hardlink-cross-dir");
        let scope = fs.mkdir("/data", true).unwrap();
        fs.mkdir("/data/sub", true).unwrap();
        let file = fs.create("/data/sub/a.log", true).unwrap();
        fs.link("/data/sub/a.log", "/data/b.log").unwrap();
        fs.delete("/data/sub/a.log", false).unwrap();

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/b.log"]);
    }

    #[test]
    fn resolve_export_inode_rejects_an_inode_whose_last_name_was_removed() {
        // Both names are gone, so the inode is too: nothing can name it again.
        let fs = test_fs("export-resolve-hardlink-last-name");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        fs.delete("/data/b.log", false).unwrap();
        fs.delete("/data/a.log", false).unwrap();

        let err = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::FileNotFound),
            "expected FileNotFound, got {:?}: {}",
            err.kind(),
            err
        );
    }

    #[test]
    fn resolve_export_inode_names_a_surviving_hard_link_after_a_restart() {
        // The alias map is derived from the edges on start, so a hard link made
        // before the daemon restarted still resolves afterwards.
        let fs = test_fs("export-resolve-hardlink-restart");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/a.log", true).unwrap();
        fs.link("/data/a.log", "/data/b.log").unwrap();
        fs.delete("/data/a.log", false).unwrap();

        fs.restore_from_rocksdb().unwrap();

        let chain = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/b.log"]);
    }

    #[test]
    fn resolve_export_inode_rejects_a_purged_inode() {
        let fs = test_fs("export-resolve-purged");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/gone.log", true).unwrap();
        fs.delete("/data/gone.log", false).unwrap();

        let err = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap_err();
        assert_file_not_found_roundtrip(&err);
    }

    #[test]
    fn resolve_export_inode_rejects_a_path_recreated_with_a_new_inode() {
        let fs = test_fs("export-resolve-recreated");
        let scope = fs.mkdir("/data", true).unwrap();
        let old = fs.create("/data/f.log", true).unwrap();
        fs.delete("/data/f.log", false).unwrap();
        let new = fs.create("/data/f.log", true).unwrap();
        assert_ne!(old.id, new.id, "a recreate must allocate a new inode");

        let err = fs
            .resolve_export_inode(old.id, Some(scope.id), Some("/data"))
            .unwrap_err();
        assert_file_not_found_roundtrip(&err);

        // The new inode resolves, and only to itself.
        let chain = fs
            .resolve_export_inode(new.id, Some(scope.id), Some("/data"))
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/f.log"]);
        assert_eq!(chain.last().unwrap().id, new.id);
    }

    #[test]
    fn resolve_export_inode_rejects_an_inode_trashed_outside_the_scope() {
        let fs = test_fs_with_trash("export-resolve-trashed");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/f.log", true).unwrap();
        let deleted = fs
            .delete_with_mode("/data/f.log", false, DeleteMode::Default)
            .unwrap();
        assert!(deleted.trashed, "the recycle bin must hold the inode");

        let err = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data"))
            .unwrap_err();
        assert_expired(&err);
        assert!(
            err.to_string().contains("outside export scope"),
            "expected an out-of-scope verdict, got: {err}"
        );
    }

    #[test]
    fn resolve_export_inode_rejects_a_replaced_export_root() {
        let fs = test_fs("export-resolve-replaced-root");
        let old_scope = fs.mkdir("/data", true).unwrap();
        fs.create("/data/f.log", true).unwrap();
        fs.delete("/data", true).unwrap();
        let new_scope = fs.mkdir("/data", true).unwrap();
        let new_file = fs.create("/data/f.log", true).unwrap();
        assert_ne!(old_scope.id, new_scope.id);

        // A handle minted against the previous dataset must not resolve into the
        // one that replaced it, even for an inode that exists in the new tree.
        let err = fs
            .resolve_export_inode(new_file.id, Some(old_scope.id), Some("/data"))
            .unwrap_err();
        assert_expired(&err);
        assert!(
            err.to_string().contains("now resolves to inode"),
            "expected a dataset-replacement verdict, got: {err}"
        );

        // Nor may the old root resolve.
        let err = fs
            .resolve_export_inode(old_scope.id, Some(old_scope.id), Some("/data"))
            .unwrap_err();
        assert_expired(&err);
    }

    #[test]
    fn resolve_export_inode_rejects_a_scope_path_that_no_longer_exists() {
        let fs = test_fs("export-resolve-missing-scope");
        let scope = fs.mkdir("/data", true).unwrap();
        let file = fs.create("/data/f.log", true).unwrap();

        // Resolution stops at the deepest existing ancestor, so `/data` must not
        // stand in for the pinned `/data/sub` just because it carries the pinned
        // inode: the dataset is the path and the inode together.
        let err = fs
            .resolve_export_inode(file.id, Some(scope.id), Some("/data/sub"))
            .unwrap_err();
        assert_expired(&err);
        assert!(err.to_string().contains("no longer exists"), "{err}");
    }

    #[test]
    fn resolve_export_inode_rejects_a_sibling_that_shares_the_scope_prefix() {
        let fs = test_fs("export-resolve-prefix-sibling");
        let scope = fs.mkdir("/data", true).unwrap();
        let sibling = fs.create("/data2/f.log", true).unwrap();

        // `/data2` is not under `/data`; a prefix comparison would wrongly admit it.
        let err = fs
            .resolve_export_inode(sibling.id, Some(scope.id), Some("/data"))
            .unwrap_err();
        assert_expired(&err);
        assert!(err.to_string().contains("outside export scope"), "{err}");
    }

    #[test]
    fn resolve_export_inode_rejects_malformed_ids() {
        let fs = test_fs("export-resolve-malformed");
        let scope = fs.mkdir("/data", true).unwrap();
        fs.create("/data/f.log", true).unwrap();

        for inode_id in [0, -7] {
            let err = fs
                .resolve_export_inode(inode_id, Some(scope.id), Some("/data"))
                .unwrap_err();
            assert_expired(&err);
        }

        let err = fs
            .resolve_export_inode(scope.id, Some(0), Some("/data"))
            .unwrap_err();
        assert_expired(&err);

        // Pinning a path without the inode it must resolve to is a caller bug.
        let err = fs
            .resolve_export_inode(scope.id, None, Some("/data"))
            .unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::InvalidArgument),
            "expected InvalidArgument, got {:?}: {}",
            err.kind(),
            err
        );

        let err = fs
            .resolve_export_inode(9_999_999, Some(scope.id), Some("/data"))
            .unwrap_err();
        assert_file_not_found_roundtrip(&err);
    }

    #[test]
    fn resolve_export_inode_checks_ancestry_when_no_scope_path_is_pinned() {
        let fs = test_fs("export-resolve-scope-id-only");
        let scope = fs.mkdir("/data", true).unwrap();
        let inside = fs.create("/data/f.log", true).unwrap();
        let outside = fs.create("/elsewhere/g.log", true).unwrap();

        let chain = fs
            .resolve_export_inode(inside.id, Some(scope.id), None)
            .unwrap();
        assert_eq!(export_chain_paths(&chain), vec!["/data", "/data/f.log"]);

        let err = fs
            .resolve_export_inode(outside.id, Some(scope.id), None)
            .unwrap_err();
        assert_expired(&err);
    }

    #[test]
    fn get_block_locations_by_id_pins_the_inode_over_the_path() {
        let fs = test_fs("export-blocks-by-id");
        fs.create("/data/a.log", true).unwrap();
        let other = fs.create("/data/b.log", true).unwrap();

        // The path and the inode disagree; the pin must win, so a path renamed
        // or replaced between resolution and open cannot redirect the read.
        let blocks = fs
            .get_block_locations_by_id("/data/a.log", Some(other.id))
            .unwrap();
        assert_eq!(blocks.status.id, other.id);

        for id in [0, -1] {
            let err = fs
                .get_block_locations_by_id("/data/a.log", Some(id))
                .unwrap_err();
            assert_expired(&err);
        }

        let err = fs
            .get_block_locations_by_id("/data/a.log", Some(9_999_999))
            .unwrap_err();
        assert_file_not_found_roundtrip(&err);
    }

    #[test]
    fn pinned_read_can_use_a_surviving_hard_link() {
        let fs = test_fs("export-pinned-hardlink");
        let file = fs.create("/data/a", true).unwrap();
        fs.link("/data/a", "/data/b").unwrap();
        fs.delete("/data/a", false).unwrap();

        let blocks = fs
            .get_block_locations_by_id("/data/b", Some(file.id))
            .unwrap();
        assert_eq!(blocks.status.id, file.id);
        assert!(fs
            .get_block_locations_by_id("/data/a", Some(file.id))
            .is_err());
    }

    #[test]
    fn export_reads_reject_staged_inodes() {
        let fs = test_fs_with_conf("export-staged-inodes", |conf| {
            conf.master.delete_stage_min_children = 2;
        });
        let file = fs.create("/victim/a", true).unwrap();
        fs.create("/victim/b", true).unwrap();
        let staged = {
            let mut dir = fs.fs_dir.write();
            fs.delete_locked(&mut dir, "/victim", true, DeleteMode::SkipTrash)
                .unwrap()
                .1
                .unwrap()
        };
        assert!(trash::is_purging_entry_path(&staged));
        assert!(fs.resolve_export_inode(file.id, None, None).is_err());
        assert!(fs
            .get_block_locations_by_id("/victim/a", Some(file.id))
            .is_err());
    }

    #[test]
    fn export_reads_require_a_serving_leader() {
        let fs = test_fs("export-serving-leader");
        let file = fs.create("/data/a", true).unwrap();
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Follower);
        assert!(matches!(
            fs.resolve_export_inode(file.id, None, None).unwrap_err(),
            FsError::NotLeaderMaster(_)
        ));
        assert!(matches!(
            fs.get_block_locations_by_id("/data/a", Some(file.id))
                .unwrap_err(),
            FsError::NotLeaderMaster(_)
        ));
    }

    #[test]
    fn export_resolver_rechecks_leadership_after_namespace_lock() {
        let fs = test_fs("export-leader-change-under-lock");
        let file = fs.create("/data/a", true).unwrap();
        let guard = fs.fs_dir.write();
        let worker = fs.clone();
        let (started, wait_started) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            started.send(()).unwrap();
            worker.resolve_export_inode(file.id, None, None)
        });
        wait_started.recv().unwrap();
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Follower);
        drop(guard);
        assert!(matches!(
            thread.join().unwrap().unwrap_err(),
            FsError::NotLeaderMaster(_)
        ));
    }

    #[test]
    fn cv_metadata_snapshot_page_walks_live_children_and_loads_file_entries() {
        let fs = test_fs("snapshot-page-borrow");
        let source = fs.create("/a/b.txt", true).unwrap();
        fs.create("/a/c/d.txt", true).unwrap();
        fs.create("/z.txt", true).unwrap();
        fs.link("/a/b.txt", "/a/b-link.txt").unwrap();

        let mut token = None;
        let mut paths = Vec::new();
        let mut pages = 0;
        loop {
            let page = fs.cv_metadata_snapshot_page(token, 2).unwrap();
            assert!(pages < 8, "snapshot pagination did not finish");
            pages += 1;
            assert!(page.entries.len() <= 2);
            paths.extend(page.entries.iter().map(|entry| entry.status.path.clone()));
            match page.next_page_token {
                Some(next) => token = Some(next),
                None => break,
            }
        }

        assert_eq!(
            paths,
            vec![
                "/".to_string(),
                "/a".to_string(),
                "/a/b-link.txt".to_string(),
                "/a/b.txt".to_string(),
                "/a/c".to_string(),
                "/a/c/d.txt".to_string(),
                "/z.txt".to_string(),
            ]
        );

        let full = fs.cv_metadata_snapshot_page(None, 100).unwrap();
        assert!(full.next_page_token.is_none());
        let dir = full
            .entries
            .iter()
            .find(|entry| entry.status.path == "/a")
            .unwrap();
        assert!(dir.status.is_dir);
        assert!(dir.blocks.is_none());
        assert_eq!(dir.status.children_num, 3);

        let link = full
            .entries
            .iter()
            .find(|entry| entry.status.path == "/a/b-link.txt")
            .unwrap();
        let file = full
            .entries
            .iter()
            .find(|entry| entry.status.path == "/a/b.txt")
            .unwrap();
        assert_eq!(link.status.name, "b-link.txt");
        assert_eq!(link.status.id, source.id);
        assert_eq!(file.status.id, source.id);
        assert!(link.blocks.is_some());
        assert!(file.blocks.is_some());
    }

    #[test]
    fn file_status_by_id_after_rename_resolves_inode_keeps_request_path() {
        // By-id status resolves the inode (id/name) but keeps the request path.
        let fs = test_fs("file-status-by-id-stale-path");
        let created = fs.create("/a/old.log", true).unwrap();
        fs.rename("/a/old.log", "/a/new.log", RenameFlags::empty())
            .unwrap();

        let status = fs
            .file_status_by_id("/a/old.log", Some(created.id))
            .unwrap();
        assert_eq!(status.id, created.id);
        assert_eq!(status.path, "/a/old.log");
        assert_eq!(status.name, "new.log");

        // Path-based status still requires the live path.
        let by_path = fs.file_status("/a/new.log").unwrap();
        assert_eq!(by_path.id, created.id);
        assert_eq!(by_path.path, "/a/new.log");

        // Write path still journals/returns the request path (no hot-path rebuild).
        let blocks = fs
            .resize_by_id(
                "/a/old.log",
                Some(created.id),
                FileAllocOpts::with_truncate(128),
            )
            .unwrap();
        assert_eq!(blocks.status.id, created.id);
        assert_eq!(blocks.status.path, "/a/old.log");
        assert_eq!(blocks.status.name, "new.log");
        assert_eq!(blocks.status.len, 128);
    }

    #[test]
    fn file_status_by_id_missing_inode_returns_file_not_found() {
        let fs = test_fs("file-status-missing-inode");
        let missing_id = 9_999_999_i64;
        let err = fs
            .file_status_by_id("/missing.log", Some(missing_id))
            .unwrap_err();
        assert_file_not_found_roundtrip(&err);
        assert!(
            err.to_string()
                .contains(&format!("inode_id={}", missing_id)),
            "expected inode_id in error context, got: {}",
            err
        );
    }

    #[test]
    fn complete_file_by_id_keeps_request_path() {
        let fs = test_fs_with_conf("complete-by-id-stale-path", |conf| {
            conf.journal.enable = true;
        });
        let created = fs.create("/b/old.log", true).unwrap();
        fs.rename("/b/old.log", "/b/new.log", RenameFlags::empty())
            .unwrap();

        let blocks = fs
            .complete_file(
                "/b/old.log",
                Some(created.id),
                64,
                vec![],
                "test-client",
                true,
                None,
            )
            .unwrap()
            .expect("only_flush should return FileBlocks");

        assert_eq!(blocks.status.id, created.id);
        assert_eq!(blocks.status.path, "/b/old.log");
        assert_eq!(blocks.status.name, "new.log");

        let entries = fs.fs_dir.read().take_entries();
        let complete = entries
            .iter()
            .find_map(|e| match e {
                crate::master::journal::JournalEntry::CompleteFile(c) => Some(c),
                _ => None,
            })
            .expect("complete must be journaled");
        assert_eq!(complete.path, "/b/old.log");
        assert_eq!(complete.file.id, created.id);
    }

    fn worker_with_status(
        id: u32,
        status: WorkerStatus,
        capacity: i64,
        available: i64,
    ) -> WorkerInfo {
        let mut worker = WorkerInfo::new(
            WorkerAddress {
                worker_id: id,
                ..Default::default()
            },
            1,
        );
        worker.status = status;
        worker.capacity = capacity;
        worker.available = available;
        worker
    }

    #[test]
    fn filesystem_info_allocatable_only_counts_live_workers() {
        // See issue #1460: statfs must report capacity eligible for new writes,
        // i.e. only Live workers. Blacklist/Decommission workers must not
        // contribute to the allocatable view (they still count toward the total
        // physical capacity).
        let fs = test_fs("allocatable-live-only");
        fs.add_test_worker(worker_with_status(1, WorkerStatus::Live, 1000, 800));
        fs.add_test_worker(worker_with_status(2, WorkerStatus::Blacklist, 2000, 1500));
        fs.add_test_worker(worker_with_status(
            3,
            WorkerStatus::Decommission,
            3000,
            2500,
        ));

        let info = fs.filesystem_info().unwrap();

        // Total physical capacity across all non-lost worker states.
        assert_eq!(info.capacity, 6000, "total capacity should sum all workers");
        assert_eq!(
            info.available, 4800,
            "total available should sum all workers"
        );
        assert_eq!(info.live_workers.len(), 1);
        assert_eq!(info.blacklist_workers.len(), 1);
        assert_eq!(info.decommission_workers.len(), 1);

        // Allocatable view mirrors allocation eligibility: Live workers only.
        assert_eq!(
            info.allocatable_capacity, 1000,
            "allocatable capacity must be Live workers only"
        );
        assert_eq!(
            info.allocatable_available, 800,
            "allocatable available must be Live workers only"
        );
    }

    #[test]
    fn filesystem_info_allocatable_excludes_failed_storage_dirs() {
        // A Live worker with a healthy dir plus a failed dir: add_storage already
        // skips failed dirs, so neither total nor allocatable capacity should
        // include the failed dir's bytes.
        let fs = test_fs("allocatable-excludes-failed");
        let mut worker = WorkerInfo::new(
            WorkerAddress {
                worker_id: 10,
                ..Default::default()
            },
            1,
        );
        worker.status = WorkerStatus::Live;
        worker.add_storage(StorageInfo {
            dir_id: 1,
            storage_id: "healthy".into(),
            failed: false,
            capacity: 1000,
            available: 800,
            ..Default::default()
        });
        worker.add_storage(StorageInfo {
            dir_id: 2,
            storage_id: "failed".into(),
            failed: true,
            capacity: 500,
            available: 400,
            ..Default::default()
        });
        fs.add_test_worker(worker);

        let info = fs.filesystem_info().unwrap();

        assert_eq!(
            info.capacity, 1000,
            "failed dir must not count toward total"
        );
        assert_eq!(info.available, 800);
        assert_eq!(info.allocatable_capacity, 1000);
        assert_eq!(info.allocatable_available, 800);
    }

    #[test]
    fn filesystem_info_allocatable_excludes_lost_workers() {
        // Lost workers live in a separate map and must not contribute to either
        // the total or the allocatable view. Insert a lost worker directly into
        // the lost map (add_test_worker only touches the live map) and assert its
        // capacity never leaks into aggregation.
        let fs = test_fs("allocatable-excludes-lost");
        fs.add_test_worker(worker_with_status(1, WorkerStatus::Live, 1000, 800));
        fs.worker_manager
            .write()
            .worker_map
            .lost_workers
            .insert(99, worker_with_status(99, WorkerStatus::Lost, 9999, 9999));

        let info = fs.filesystem_info().unwrap();

        // The lost worker is reported but its bytes stay out of both views.
        assert_eq!(info.lost_workers.len(), 1);
        assert_eq!(
            info.capacity, 1000,
            "lost worker capacity must not leak into total"
        );
        assert_eq!(info.available, 800);
        assert_eq!(
            info.allocatable_capacity, 1000,
            "lost worker capacity must not leak into allocatable"
        );
        assert_eq!(info.allocatable_available, 800);
    }

    #[test]
    fn worker_info_rest_json_omits_scheduled_fields() {
        let mut worker = worker_with_status(1, WorkerStatus::Live, 1000, 800);
        worker.scheduled_bytes = 128;
        worker.scheduled_since_ms = 99;
        let json = serde_json::to_string(&worker).unwrap();
        assert!(!json.contains("scheduled_bytes"));
        assert!(!json.contains("scheduled_since_ms"));
    }

    #[test]
    fn assign_worker_retry_does_not_leak_scheduled_bytes() {
        let fs = test_fs("assign-worker-retry-unschedule");
        let capacity = 1 << 30;
        fs.add_test_worker(worker_with_status(
            1,
            WorkerStatus::Live,
            capacity,
            capacity,
        ));

        let created = fs.create("/retry.log", true).unwrap();
        let blocks = fs
            .resize(
                "/retry.log",
                FileAllocOpts::with_alloc(created.block_size, FileAllocMode::DEFAULT),
            )
            .unwrap();
        let located = &blocks.block_locs[0];
        assert!(located.block.alloc_opts.is_some());
        assert!(located.locs.is_empty());
        let block = located.block.clone();
        let client = ClientAddress::default();

        fs.assign_worker("/retry.log", block.clone(), client.clone(), vec![])
            .unwrap();
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            created.block_size
        );

        // Idempotent retry must not stack a second reservation on top of the
        // first successful assignment.
        fs.assign_worker("/retry.log", block.clone(), client.clone(), vec![])
            .unwrap();
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            created.block_size
        );

        // After heartbeat reports the write, leftover reservation is gone.
        // Another retry still must not leak scheduled_bytes.
        {
            let mut wm = fs.worker_manager.write();
            let worker = wm.worker_map.workers.get_mut(&1).unwrap();
            let prev = worker.available;
            worker.available = prev - created.block_size;
            worker.reclaim_scheduled_from_heartbeat(prev);
            assert_eq!(worker.scheduled_bytes, 0);
        }

        fs.assign_worker("/retry.log", block, client, vec![])
            .unwrap();
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            0
        );
    }

    fn replacement_fixture(name: &str, workers: &[u32]) -> (MasterFilesystem, LocatedBlock, i64) {
        let fs = test_fs(name);
        for id in workers {
            fs.add_test_worker(worker_with_status(
                *id,
                WorkerStatus::Live,
                1 << 40,
                1 << 40,
            ));
        }
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(3)
            .client_name("client-1".to_string())
            .build();
        let status = fs
            .create_with_opts("/replace.log", opts, OpenFlags::new_create())
            .unwrap();
        let located = fs
            .add_block(
                "/replace.log",
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        assert_eq!(located.locs.len(), 3);
        (fs, located, status.block_size)
    }

    fn scheduled(fs: &MasterFilesystem, worker_id: u32) -> i64 {
        fs.worker_manager
            .read()
            .get_worker(worker_id)
            .unwrap()
            .scheduled_bytes
    }

    fn pending_loc_ids(fs: &MasterFilesystem) -> Vec<u32> {
        // Read the stored inode: pending locations live in `BlockMeta::locs`.
        let fs_dir = fs.fs_dir.read();
        let inode = MasterFilesystem::resolve_file_inode(&fs_dir, "/replace.log", None).unwrap();
        let file = inode.as_file_ref().unwrap();
        file.blocks[0]
            .locs
            .as_ref()
            .unwrap()
            .iter()
            .map(|loc| loc.worker_id)
            .collect()
    }

    #[test]
    fn replace_block_workers_swaps_the_failed_replica_and_moves_its_credit() {
        let (fs, located, block_size) = replacement_fixture("replace-swaps-failed", &[1, 2, 3, 4]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();
        let spare = *[1, 2, 3, 4].iter().find(|id| !ids.contains(id)).unwrap();
        let failed = ids[1];
        assert_eq!(scheduled(&fs, failed), block_size);
        assert_eq!(scheduled(&fs, spare), 0);

        let replaced = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![failed],
                ClientAddress::default(),
                vec![],
            )
            .unwrap();
        let new_ids: Vec<u32> = replaced.locs.iter().map(|w| w.worker_id).collect();
        assert_eq!(new_ids, vec![ids[0], ids[2], spare]);
        assert_eq!(replaced.block.id, located.block.id);
        assert_eq!(replaced.block.len, 0);
        // The pending block's stored locations follow the replacement, so
        // release and delete target the new replica set.
        assert_eq!(pending_loc_ids(&fs), new_ids);
        // The reservation moves from the failed worker to the new one.
        assert_eq!(scheduled(&fs, failed), 0);
        assert_eq!(scheduled(&fs, spare), block_size);

        // A retry of the same request changes nothing and stacks no credit.
        let retried = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![failed],
                ClientAddress::default(),
                vec![],
            )
            .unwrap();
        let retried_ids: Vec<u32> = retried.locs.iter().map(|w| w.worker_id).collect();
        assert_eq!(retried_ids, new_ids);
        assert_eq!(scheduled(&fs, spare), block_size);
    }

    #[test]
    fn replace_block_workers_ignores_duplicate_and_unknown_failed_ids() {
        let (fs, located, block_size) = replacement_fixture("replace-dedupe", &[1, 2, 3, 4]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();
        let spare = *[1, 2, 3, 4].iter().find(|id| !ids.contains(id)).unwrap();

        // Repeats and non-replica ids would ask for three workers with only
        // one spare if they were counted.
        let replaced = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![ids[1], ids[1], ids[1], 9001, 9002],
                ClientAddress::default(),
                vec![],
            )
            .unwrap();
        let new_ids: Vec<u32> = replaced.locs.iter().map(|w| w.worker_id).collect();
        assert_eq!(new_ids, vec![ids[0], ids[2], spare]);
        assert_eq!(pending_loc_ids(&fs), new_ids);
        assert_eq!(scheduled(&fs, spare), block_size);
        assert_eq!(scheduled(&fs, ids[1]), 0);
    }

    #[test]
    fn replace_block_workers_excludes_failed_ids_already_replaced() {
        let (fs, located, block_size) = replacement_fixture("replace-keeps-out", &[1, 2, 3, 4]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();
        let spare = *[1, 2, 3, 4].iter().find(|id| !ids.contains(id)).unwrap();
        let replace = |failed: Vec<u32>| {
            fs.replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                failed,
                ClientAddress::default(),
                vec![],
            )
        };

        let first = replace(vec![ids[1]]).unwrap();
        let first_ids: Vec<u32> = first.locs.iter().map(|w| w.worker_id).collect();
        assert_eq!(first_ids, vec![ids[0], ids[2], spare]);

        // The spare fails too. The client lists every failure for the block,
        // since its breaker may still allow ids[1] (#2967). ids[1] is no
        // longer a replica, but listing it keeps it out: no worker is left.
        let err = replace(vec![ids[1], spare]).unwrap_err();
        assert!(matches!(err, FsError::NoAvailableWorker(_)), "{err:?}");
        assert_eq!(pending_loc_ids(&fs), first_ids);
        assert_eq!(scheduled(&fs, ids[1]), 0);
        assert_eq!(scheduled(&fs, spare), block_size);
    }

    #[test]
    fn replace_block_workers_adds_no_worker_beyond_the_replication_factor() {
        let (fs, located, block_size) = replacement_fixture("replace-cap", &[1, 2, 3, 4, 5]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();
        let spares: Vec<u32> = [1, 2, 3, 4, 5]
            .into_iter()
            .filter(|id| !ids.contains(id))
            .collect();
        // Lower the stored replication factor so the two survivors meet it.
        // SetAttr does not change replicas, so write the inode directly.
        {
            let fs_dir = fs.fs_dir.write();
            let mut inode =
                MasterFilesystem::resolve_file_inode(&fs_dir, "/replace.log", None).unwrap();
            inode.as_file_mut().unwrap().replicas = 2;
            fs_dir.store.apply_new_block(inode.as_ref(), &[]).unwrap();
        }

        let replaced = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![ids[1]],
                ClientAddress::default(),
                vec![],
            )
            .unwrap();
        let new_ids: Vec<u32> = replaced.locs.iter().map(|w| w.worker_id).collect();
        assert_eq!(new_ids, vec![ids[0], ids[2]]);
        assert_eq!(pending_loc_ids(&fs), new_ids);
        // The stale replica leaves and its credit is settled, but no spare
        // worker is chosen or reserved.
        assert_eq!(scheduled(&fs, ids[1]), 0);
        assert_eq!(scheduled(&fs, ids[0]), block_size);
        for id in spares {
            assert_eq!(scheduled(&fs, id), 0);
        }
    }

    #[test]
    fn replace_block_workers_without_a_free_worker_leaves_the_block_unchanged() {
        let (fs, located, block_size) = replacement_fixture("replace-no-free", &[1, 2, 3]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();

        let err = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![ids[0]],
                ClientAddress::default(),
                vec![],
            )
            .unwrap_err();
        // The message depends on the worker policy; the block must not change.
        assert!(matches!(err, FsError::NoAvailableWorker(_)), "{err:?}");
        assert!(
            err.to_string().contains("No available worker")
                || err.to_string().contains("No eligible workers"),
            "{err}"
        );
        assert_eq!(pending_loc_ids(&fs), ids);
        for id in ids {
            assert_eq!(scheduled(&fs, id), block_size);
        }
    }

    #[test]
    fn replace_block_workers_honours_client_exclude_workers() {
        let (fs, located, _) = replacement_fixture("replace-exclude", &[1, 2, 3, 4]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();
        let spare = *[1, 2, 3, 4].iter().find(|id| !ids.contains(id)).unwrap();

        // The only spare is on the client's exclude list.
        let err = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![ids[0]],
                ClientAddress::default(),
                vec![spare],
            )
            .unwrap_err();
        // The message depends on the worker policy; the block must not change.
        assert!(matches!(err, FsError::NoAvailableWorker(_)), "{err:?}");
        assert!(
            err.to_string().contains("No available worker")
                || err.to_string().contains("No eligible workers"),
            "{err}"
        );
        assert_eq!(pending_loc_ids(&fs), ids);
    }

    #[test]
    fn replace_block_workers_maps_only_the_no_worker_case_to_no_available_worker() {
        let (fs, located, _) = replacement_fixture("replace-error-kind", &[1, 2, 3]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();

        // Every worker excluded: the real "no spare worker" case.
        let no_worker = fs
            .worker_manager
            .write()
            .choose_worker(ChooseContext::with_num(1, 0, ids.clone()))
            .unwrap_err();
        let err = NoAvailableWorker::into_fs_error(no_worker);
        assert!(matches!(err, FsError::NoAvailableWorker(_)), "{err:?}");

        // Any other selection error is internal: it must stay an ordinary
        // error so the client counts it as `rpc_error`, not `degraded`.
        let internal = fs
            .worker_manager
            .write()
            .choose_worker(ChooseContext::with_num(0, 0, vec![]))
            .unwrap_err();
        let msg = internal.to_string();
        let err = NoAvailableWorker::into_fs_error(internal);
        assert!(matches!(err, FsError::Common(_)), "{err:?}");
        assert!(err.to_string().contains(&msg), "{err}");
    }

    #[test]
    fn replace_block_workers_rejects_written_or_earlier_blocks() {
        let (fs, located, block_size) = replacement_fixture("replace-rejects", &[1, 2, 3, 4]);
        let ids: Vec<u32> = located.locs.iter().map(|w| w.worker_id).collect();
        let commit = |len: i64| CommitBlock {
            block_id: located.block.id,
            block_len: len,
            locations: ids
                .iter()
                .map(|id| BlockLocation::new(*id, StorageType::Disk))
                .collect(),
        };

        // A flushed block has data on its replicas.
        fs.complete_file(
            "/replace.log",
            None,
            10,
            vec![commit(10)],
            "client-1",
            true,
            None,
        )
        .unwrap();
        let err = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![ids[0]],
                ClientAddress::default(),
                vec![],
            )
            .unwrap_err();
        assert!(err.to_string().contains("already has data"), "{err}");

        // Fill the block and allocate the next one: the first block is no
        // longer the last one.
        fs.add_block(
            "/replace.log",
            None,
            ClientAddress::default(),
            vec![commit(block_size)],
            vec![],
            block_size,
            Some(located.block.clone()),
        )
        .unwrap();
        let err = fs
            .replace_block_workers(
                "/replace.log",
                None,
                located.block.id,
                vec![ids[0]],
                ClientAddress::default(),
                vec![],
            )
            .unwrap_err();
        assert!(err.to_string().contains("is not the last block"), "{err}");
    }

    #[test]
    fn assign_worker_commit_settles_through_entry_path() {
        let fs = test_fs("assign-worker-settle");
        let capacity = 1 << 40;
        fs.add_test_worker(worker_with_status(
            1,
            WorkerStatus::Live,
            capacity,
            capacity,
        ));

        let created = fs.create("/assign/settle.log", true).unwrap();
        let blocks = fs
            .resize(
                "/assign/settle.log",
                FileAllocOpts::with_alloc(created.block_size, FileAllocMode::DEFAULT),
            )
            .unwrap();
        let block = blocks.block_locs[0].block.clone();
        let located = fs
            .assign_worker(
                "/assign/settle.log",
                block,
                ClientAddress::default(),
                vec![],
            )
            .unwrap();
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            created.block_size
        );

        // The commit settles the credit bound by assign_worker: removing that
        // bind call leaves the full block reserved and fails this assertion.
        let mut commit = CommitBlock::from(&located);
        commit.block_len = 4096;
        fs.complete_file(
            "/assign/settle.log",
            None,
            4096,
            vec![commit],
            "client",
            false,
            None,
        )
        .unwrap();
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            4096
        );
    }

    #[test]
    fn soft_delete_moves_file_into_trash_with_origin_metadata() {
        let fs = test_fs_with_trash("soft-file");
        fs.create("/data/a.log", true).unwrap();

        fs.delete_with_mode("/data/a.log", false, DeleteMode::Default)
            .unwrap();

        assert!(matches!(
            fs.get_block_locations("/data/a.log").unwrap_err(),
            FsError::FileNotFound(_)
        ));

        let mut entries = fs.list_trash().unwrap();
        assert_eq!(entries.len(), 1);
        let entry = entries.remove(0);
        assert_eq!(
            entry
                .status
                .x_attr
                .get(trash::TRASH_XATTR_ORIGIN)
                .map(Vec::as_slice),
            Some(b"/data/a.log".as_slice())
        );
        let delete_ms = entry.delete_ms;
        assert_eq!(
            entry
                .status
                .x_attr
                .get(trash::TRASH_XATTR_DELETE_MS)
                .map(Vec::as_slice),
            Some(delete_ms.to_le_bytes().as_slice())
        );
        assert!(delete_ms > 0);
        assert!(entry.status.name.starts_with(&format!("{}-", delete_ms)));
    }

    #[test]
    fn soft_delete_moves_directory_subtree_into_trash() {
        let fs = test_fs_with_trash("soft-dir");
        fs.create("/dir/child.log", true).unwrap();

        let err = fs
            .delete_with_mode("/dir", false, DeleteMode::Default)
            .unwrap_err();
        assert!(matches!(err, FsError::DirNotEmpty(_)), "got {:?}", err);

        fs.delete_with_mode("/dir", true, DeleteMode::Default)
            .unwrap();

        let entries = fs.list_trash().unwrap();
        assert_eq!(entries.len(), 1);
        let trashed_child = format!("{}/child.log", entries[0].path);
        assert!(fs.get_block_locations(&trashed_child).is_ok());
        assert!(fs.get_block_locations("/dir/child.log").is_err());
    }

    #[test]
    fn deleting_a_hard_link_keeps_hard_unlink_semantics() {
        let fs = test_fs_with_trash("hardlink");
        fs.create("/a.log", true).unwrap();
        fs.link("/a.log", "/b.log").unwrap();

        fs.delete_with_mode("/a.log", false, DeleteMode::Default)
            .unwrap();

        assert!(fs.get_block_locations("/b.log").is_ok());
        assert!(fs.list_options("/.Trash", ListOptions::default()).is_err());
    }

    #[test]
    fn skip_trash_deletes_permanently() {
        let fs = test_fs_with_trash("skip-trash");
        fs.create("/keep.log", true).unwrap();

        fs.delete_with_mode("/keep.log", false, DeleteMode::SkipTrash)
            .unwrap();

        assert!(fs.get_block_locations("/keep.log").is_err());
        assert!(fs.list_options("/.Trash", ListOptions::default()).is_err());
    }

    #[test]
    fn soft_delete_falls_back_to_hard_delete_when_disabled() {
        let fs = test_fs("trash-disabled");
        fs.create("/a.log", true).unwrap();

        fs.delete_with_mode("/a.log", false, DeleteMode::Default)
            .unwrap();

        assert!(fs.get_block_locations("/a.log").is_err());
        assert!(fs.list_options("/.Trash", ListOptions::default()).is_err());
    }

    #[test]
    fn trash_move_and_purge_transfer_directory_link_counts() {
        let fs = test_fs_with_trash("trash-nlink");
        fs.mkdir("/parent", true).unwrap();
        fs.mkdir("/parent/child", true).unwrap();
        let parent_nlink = fs.file_status("/parent").unwrap().nlink;

        fs.delete_with_mode("/parent/child", true, DeleteMode::Default)
            .unwrap();

        assert_eq!(
            fs.file_status("/parent").unwrap().nlink,
            parent_nlink - 1,
            "the source parent must drop the moved directory link"
        );
        let mut entries = fs.list_trash().unwrap();
        let entry = entries.remove(0);
        let checkpoint_path = entry.path.rsplit_once('/').unwrap().0.to_string();
        let checkpoint_nlink = fs.file_status(&checkpoint_path).unwrap().nlink;

        fs.delete_with_mode(&entry.path, true, DeleteMode::Default)
            .unwrap();

        assert_eq!(
            fs.file_status(&checkpoint_path).unwrap().nlink,
            checkpoint_nlink - 1,
            "purging the entry must drop its checkpoint directory link"
        );
    }

    #[test]
    fn client_set_attr_cannot_touch_internal_xattrs() {
        let fs = test_fs("internal-xattr");
        fs.create("/a.log", true).unwrap();

        for key in [trash::TRASH_XATTR_ORIGIN, trash::TRASH_XATTR_DELETE_MS] {
            let err = fs
                .set_attr(
                    "/a.log",
                    SetAttrOptsBuilder::new()
                        .add_x_attr(key, b"x".to_vec())
                        .build(),
                )
                .unwrap_err();
            assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

            let err = fs
                .set_attr(
                    "/a.log",
                    SetAttrOptsBuilder::new().remove_x_attr(key).build(),
                )
                .unwrap_err();
            assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);
        }
    }

    #[test]
    fn trash_root_is_protected_and_entries_are_purged_permanently() {
        let fs = test_fs_with_trash("trash-purge");
        fs.create("/a.log", true).unwrap();
        fs.delete_with_mode("/a.log", false, DeleteMode::Default)
            .unwrap();

        let err = fs
            .delete_with_mode("/.Trash", true, DeleteMode::Default)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        let entries = fs.list_trash().unwrap();
        let entry_path = entries[0].path.clone();
        fs.delete_with_mode(&entry_path, true, DeleteMode::Default)
            .unwrap();
        assert!(fs.list_trash().unwrap().is_empty());
    }

    // Expiry is a permanent removal. Sending it through the recycle bin kept
    // the blocks for another retention window while the executor reported the
    // length as reclaimed, so the freed space never showed up.
    #[test]
    fn ttl_expiry_bypasses_the_recycle_bin() {
        use crate::master::meta::inode::ttl::InodeTtlExecutor;

        let fs = test_fs_with_trash("ttl-permanent");
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .ttl_ms(1)
            .ttl_action(TtlAction::Delete)
            .build();
        fs.create_with_opts(
            "/ttl/expired.log",
            opts,
            OpenFlags::new_create().set_overwrite(true),
        )
        .unwrap();
        fs.complete_file("/ttl/expired.log", None, 10, vec![], "", false, None)
            .unwrap();
        let inode_id = fs.file_status("/ttl/expired.log").unwrap().id;
        std::thread::sleep(std::time::Duration::from_millis(10));

        let executor = InodeTtlExecutor::with_managers(fs.clone());
        let (handled, _, reclaimed) = executor.execute_by_id(inode_id).unwrap();

        assert!(handled);
        assert_eq!(reclaimed, 10, "the expired length is reported as reclaimed");
        assert!(fs.file_status("/ttl/expired.log").is_err());
        assert!(
            fs.list_trash().unwrap().is_empty(),
            "an expired file must not become restorable"
        );
    }

    #[test]
    fn ttl_does_not_expunge_trashed_entries() {
        use crate::master::meta::inode::ttl::InodeTtlExecutor;

        let fs = test_fs_with_trash("ttl-trash");
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .ttl_ms(1)
            .ttl_action(TtlAction::Delete)
            .build();
        fs.create_with_opts(
            "/ttl/expired.log",
            opts,
            OpenFlags::new_create().set_overwrite(true),
        )
        .unwrap();
        fs.complete_file("/ttl/expired.log", None, 0, vec![], "", false, None)
            .unwrap();
        let inode_id = fs.file_status("/ttl/expired.log").unwrap().id;
        std::thread::sleep(std::time::Duration::from_millis(50));

        fs.delete_with_mode("/ttl/expired.log", false, DeleteMode::Default)
            .unwrap();
        let entries = fs.list_trash().unwrap();
        let trashed_path = entries[0].path.clone();

        let executor = InodeTtlExecutor::with_managers(fs.clone());
        let (handled, _, reclaimed) = executor.execute_by_id(inode_id).unwrap();

        assert!(handled);
        assert_eq!(
            reclaimed, 0,
            "a skipped trash entry must not report reclaimed bytes"
        );
        assert!(fs.get_block_locations(&trashed_path).is_ok());
    }

    #[test]
    fn list_trash_reports_origin_time_and_status() {
        let fs = test_fs_with_trash("trash-list");
        fs.create("/a.log", true).unwrap();
        fs.create("/b.log", true).unwrap();
        fs.delete_with_mode("/a.log", false, DeleteMode::Default)
            .unwrap();
        fs.delete_with_mode("/b.log", false, DeleteMode::Default)
            .unwrap();

        let entries = fs.list_trash().unwrap();
        assert_eq!(entries.len(), 2);

        let mut origins: Vec<&str> = entries.iter().map(|e| e.origin.as_str()).collect();
        origins.sort();
        assert_eq!(origins, vec!["/a.log", "/b.log"]);

        for entry in &entries {
            assert!(entry.path.starts_with("/.Trash/"));
            assert_eq!(entry.status.path, entry.path);
            assert!(entry.delete_ms > 0);
            assert!(entry
                .status
                .name
                .starts_with(&format!("{}-", entry.delete_ms)));
        }
    }

    #[test]
    fn list_trash_page_resumes_without_repeating_entries() {
        let fs = test_fs_with_trash("trash-list-page");
        for i in 0..250 {
            fs.create(format!("/p-{}.log", i), true).unwrap();
        }
        for i in 0..250 {
            fs.delete_with_mode(format!("/p-{}.log", i), false, DeleteMode::Default)
                .unwrap();
        }

        let mut page_sizes = Vec::new();
        let mut paths = Vec::new();
        let mut cursor = None;
        loop {
            let page = fs.list_trash_page(cursor.as_ref(), 100).unwrap();
            page_sizes.push(page.entries.len());
            paths.extend(page.entries.into_iter().map(|entry| entry.path));
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }

        assert_eq!(page_sizes, vec![100, 100, 50]);
        assert_eq!(paths.len(), 250);
        let unique: HashSet<&String> = paths.iter().collect();
        assert_eq!(unique.len(), 250, "a page must not repeat an entry");

        assert_eq!(fs.list_trash().unwrap().len(), 250);
    }

    #[test]
    fn list_status_and_options_are_literal_but_glob_status_expands() {
        let fs = test_fs("literal-list");
        fs.mkdir("/data/run[1]", true).unwrap();
        fs.create("/data/run1/child.log", true).unwrap();

        // `[` is a file-name character for the literal listing APIs.
        assert!(fs.list_status("/data/run[1]").unwrap().is_empty());
        assert!(fs
            .list_options("/data/run[1]", ListOptions::default())
            .unwrap()
            .statuses
            .is_empty());

        // The explicit glob entry point treats `[1]` as a character class.
        let globbed = fs.glob_status("/data/run[1]").unwrap();
        assert_eq!(globbed.len(), 1);
        assert!(globbed[0].path.ends_with("run1/child.log"));

        // An escaped metacharacter is the literal name: the empty `run[1]` dir.
        assert!(fs.glob_status("/data/run\\[1\\]").unwrap().is_empty());
    }

    #[test]
    fn glob_entries_returns_matches_not_children() {
        let fs = test_fs("glob-entries");
        fs.mkdir("/data/run1", true).unwrap();
        fs.create("/data/run1/child.log", true).unwrap();
        fs.mkdir("/data/run[1]", true).unwrap();

        // A matched directory is returned as the entry itself, not its children.
        let entries = fs.glob_entries("/data/run[1]").unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].is_dir);
        assert!(entries[0].path.ends_with("run1"));

        // A literal path returns its own status.
        let literal = fs.glob_entries("/data/run\\[1\\]").unwrap();
        assert_eq!(literal.len(), 1);
        assert!(literal[0].is_dir);
        assert!(literal[0].path.ends_with("run[1]"));
    }

    // A full `/.Trash` page must still return `limit` visible entries even though
    // the master-owned `.pending`/`.purging` staging dirs are filtered out after
    // the limit is applied; otherwise the web browser disables Load more early.
    #[test]
    fn list_options_refills_trash_page_after_hiding_staging() {
        let fs = test_fs_with_trash("trash-list-options-refill");
        {
            let mut fs_dir = fs.fs_dir.write();
            let mut names = vec![
                trash::TRASH_PENDING_NAME.to_string(),
                trash::TRASH_PURGING_NAME.to_string(),
            ];
            for i in 0..120 {
                names.push(format!("cp-{:03}", i));
            }
            for name in names {
                let inp = InodePath::resolve(
                    fs_dir.root_ptr(),
                    format!("{}/{}", trash::TRASH_ROOT, name),
                    &fs_dir.store,
                )
                .unwrap();
                fs_dir.mkdir(inp, MkdirOpts::with_create(true)).unwrap();
            }
        }

        let page = fs
            .list_options(
                trash::TRASH_ROOT,
                ListOptions {
                    limit: Some(101),
                    start_after: None,
                },
            )
            .unwrap();
        assert_eq!(page.len(), 101, "a full page must reach the visible limit");
        assert_eq!(page.first().unwrap().name, "cp-000");
        assert!(page
            .iter()
            .all(|s| s.name != trash::TRASH_PENDING_NAME && s.name != trash::TRASH_PURGING_NAME));

        let mut names = Vec::new();
        let mut cursor = None;
        loop {
            let page = fs
                .list_options(
                    trash::TRASH_ROOT,
                    ListOptions {
                        limit: Some(100),
                        start_after: cursor.clone(),
                    },
                )
                .unwrap();
            if page.is_empty() {
                break;
            }
            cursor = Some(page.last().unwrap().name.clone());
            names.extend(page.into_iter().map(|s| s.name));
        }
        assert_eq!(names.len(), 120);
        let unique: HashSet<&String> = names.iter().collect();
        assert_eq!(unique.len(), 120, "paging must not repeat or drop entries");
    }

    // Pre-checkpoint binaries left entries directly under the trash root. They
    // must keep paginating, scanning and restoring alongside checkpoint dirs.
    #[test]
    fn legacy_flat_entries_stay_listable_and_restorable() {
        let fs = test_fs_with_trash("trash-legacy-flat");
        for i in 0..3 {
            fs.create(format!("/legacy-{}.log", i), true).unwrap();
            fs.delete_with_mode(format!("/legacy-{}.log", i), false, DeleteMode::Default)
                .unwrap();
        }
        let entries = fs.list_trash().unwrap();
        assert_eq!(entries.len(), 3);

        let mut flat = Vec::new();
        {
            let mut fs_dir = fs.fs_dir.write();
            for entry in &entries {
                let name = entry.path.rsplit('/').next().unwrap();
                let src =
                    InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store).unwrap();
                let dst = InodePath::resolve(
                    fs_dir.root_ptr(),
                    format!("{}/{}", trash::TRASH_ROOT, name),
                    &fs_dir.store,
                )
                .unwrap();
                fs_dir.rename(&src, &dst, RenameFlags::NO_REPLACE).unwrap();
                flat.push(dst.path().to_string());
            }
        }

        let mut paged = Vec::new();
        let mut cursor = None;
        loop {
            let page = fs.list_trash_page(cursor.as_ref(), 1).unwrap();
            paged.extend(page.entries.into_iter().map(|entry| entry.path));
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        flat.sort();
        assert_eq!(
            paged, flat,
            "legacy entries must paginate in name order without gaps"
        );

        let first = fs.scan_expired_trash(i64::MAX, 2, None).unwrap();
        assert_eq!(first.paths.len(), 2);
        let second = fs
            .scan_expired_trash(i64::MAX, 2, first.next_after.as_deref())
            .unwrap();
        assert_eq!(second.paths.len(), 1);
        assert!(second.next_after.is_none(), "the bin is exhausted");

        let restored = fs.restore_trash(&flat[0], None, false).unwrap();
        assert!(restored.dst.starts_with("/legacy-"), "got {}", restored.dst);
        let left = fs.list_trash().unwrap();
        assert_eq!(left.len(), 2);
        assert!(left.iter().all(|entry| entry.path != flat[0]));
    }

    // Children inside a checkpoint that are not entries must be skipped, and a
    // cursor that stops on one must still parse and resume.
    #[test]
    fn foreign_children_in_a_checkpoint_do_not_poison_pagination() {
        let fs = test_fs_with_trash("trash-foreign-child");
        fs.create("/a.log", true).unwrap();
        fs.create("/b.log", true).unwrap();
        fs.delete_with_mode("/a.log", false, DeleteMode::Default)
            .unwrap();
        fs.delete_with_mode("/b.log", false, DeleteMode::Default)
            .unwrap();

        let entries = fs.list_trash().unwrap();
        assert_eq!(entries.len(), 2);
        let checkpoint = entries[0].path.rsplit_once('/').unwrap().0.to_string();

        {
            let mut fs_dir = fs.fs_dir.write();
            for name in ["0000000000000-999", "zzz"] {
                let inp = InodePath::resolve(
                    fs_dir.root_ptr(),
                    format!("{}/{}", checkpoint, name),
                    &fs_dir.store,
                )
                .unwrap();
                fs_dir.mkdir(inp, MkdirOpts::with_create(false)).unwrap();
            }
        }

        assert_eq!(
            fs.list_trash().unwrap().len(),
            2,
            "foreign children are not entries"
        );

        let after = trash::TrashCursor {
            path: format!("{}/zzz", checkpoint),
        };
        let page = fs.list_trash_page(Some(&after), 10).unwrap();
        assert!(
            page.entries
                .iter()
                .all(|entry| entry.path != entries[0].path),
            "resuming after a skipped child must not repeat the entry"
        );
    }

    #[test]
    fn restore_trash_reports_the_effective_destination_and_status() {
        let fs = test_fs_with_trash("trash-restore-outcome");
        fs.create("/a.log", true).unwrap();
        fs.delete_with_mode("/a.log", false, DeleteMode::Default)
            .unwrap();
        let entry = fs.list_trash().unwrap().remove(0);

        assert_eq!(fs.restore_dst(&entry.path, None).unwrap(), "/a.log");
        assert_eq!(
            fs.restore_dst(&entry.path, Some("/b.log")).unwrap(),
            "/b.log"
        );

        let restored = fs.restore_trash(&entry.path, None, false).unwrap();
        assert_eq!(restored.dst, "/a.log");
        assert_eq!(restored.status.path, "/a.log");
        assert!(restored.replaced.is_none());
        assert!(fs.list_trash().unwrap().is_empty());
    }

    #[test]
    fn restore_trash_without_dst_reports_a_missing_origin_parent() {
        let fs = test_fs_with_trash("trash-restore-missing-parent");
        fs.mkdir("/data", true).unwrap();
        fs.create("/data/a.log", true).unwrap();
        fs.delete_with_mode("/data/a.log", false, DeleteMode::Default)
            .unwrap();
        fs.delete_with_mode("/data", true, DeleteMode::Default)
            .unwrap();

        let entry = fs
            .list_trash()
            .unwrap()
            .into_iter()
            .find(|entry| entry.origin == "/data/a.log")
            .unwrap();

        let err = fs.restore_trash(&entry.path, None, false).unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {err:?}");
        assert!(
            err.to_string().contains("parent directory"),
            "message should explain the missing parent, got {err}"
        );

        let err = fs
            .restore_trash(&entry.path, Some("/data/a.log"), false)
            .unwrap_err();
        assert!(matches!(err, FsError::FileNotFound(_)), "got {err:?}");
    }

    #[test]
    fn restore_trash_moves_entry_back_to_origin() {
        let fs = test_fs_with_trash("trash-restore");
        fs.create("/data/a.log", true).unwrap();
        fs.delete_with_mode("/data/a.log", false, DeleteMode::Default)
            .unwrap();

        let entry = fs.list_trash().unwrap().remove(0);
        assert!(fs.get_block_locations(&entry.path).is_ok());

        fs.restore_trash(&entry.path, None, false).unwrap();

        assert!(fs.get_block_locations("/data/a.log").is_ok());
        assert!(fs.get_block_locations(&entry.path).is_err());
        assert!(fs.list_trash().unwrap().is_empty());
        let status = fs.file_status("/data/a.log").unwrap();
        assert!(!status.x_attr.contains_key(trash::TRASH_XATTR_ORIGIN));
        assert!(!status.x_attr.contains_key(trash::TRASH_XATTR_DELETE_MS));
    }

    #[test]
    fn restore_trash_restores_directory_subtrees() {
        let fs = test_fs_with_trash("trash-restore-dir");
        fs.create("/data/child.log", true).unwrap();
        fs.delete_with_mode("/data", true, DeleteMode::Default)
            .unwrap();

        let entry = fs.list_trash().unwrap().remove(0);
        fs.restore_trash(&entry.path, None, false).unwrap();

        assert!(fs.get_block_locations("/data/child.log").is_ok());
        assert!(fs.list_trash().unwrap().is_empty());
    }

    #[test]
    fn restore_trash_validates_destination_and_overwrites_on_request() {
        let fs = test_fs_with_trash("trash-restore-dst");
        fs.create("/src.log", true).unwrap();
        fs.delete_with_mode("/src.log", false, DeleteMode::Default)
            .unwrap();
        let entry = fs.list_trash().unwrap().remove(0);

        let err = fs
            .restore_trash(&entry.path, Some("/.Trash/other"), false)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        let err = fs
            .restore_trash(&entry.path, Some("/missing/src.log"), false)
            .unwrap_err();
        assert!(matches!(err, FsError::FileNotFound(_)), "got {:?}", err);
        assert_eq!(fs.list_trash().unwrap().len(), 1);

        fs.mkdir("/dst", true).unwrap();
        fs.create("/dst/src.log", true).unwrap();
        let err = fs
            .restore_trash(&entry.path, Some("/dst/src.log"), false)
            .unwrap_err();
        assert!(
            matches!(err, FsError::FileAlreadyExists(_)),
            "got {:?}",
            err
        );
        assert_eq!(fs.list_trash().unwrap().len(), 1);

        fs.restore_trash(&entry.path, Some("/dst/src.log"), true)
            .unwrap();
        assert!(fs.get_block_locations("/dst/src.log").is_ok());
        assert!(fs.list_trash().unwrap().is_empty());
    }

    #[test]
    fn restore_trash_rejects_paths_outside_the_trash() {
        let fs = test_fs_with_trash("trash-restore-invalid");
        fs.create("/plain.log", true).unwrap();

        for path in [
            "/plain.log",
            "/.Trash",
            "/.Trash/",
            "/.Trash/a/b",
            "/.Trash/missing",
        ] {
            let err = fs.restore_trash(path, None, false).unwrap_err();
            assert!(
                matches!(err, FsError::InvalidArgument(_)),
                "{} -> {:?}",
                path,
                err
            );
        }

        let err = fs
            .restore_trash("/.Trash/1700000000000-42", None, false)
            .unwrap_err();
        assert!(matches!(err, FsError::FileNotFound(_)), "got {:?}", err);
    }

    #[test]
    fn empty_trash_purges_entries_but_keeps_the_trash_root() {
        let fs = test_fs_with_trash("trash-empty");
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);

        let empty = fs.empty_trash().unwrap();
        assert_eq!(empty.inodes, 0);
        assert!(fs.list_options("/.Trash", ListOptions::default()).is_err());

        fs.create("/dir/child.log", true).unwrap();
        fs.create("/keep.log", true).unwrap();
        fs.delete_with_mode("/dir", true, DeleteMode::Default)
            .unwrap();
        fs.delete_with_mode("/keep.log", false, DeleteMode::Default)
            .unwrap();
        assert_eq!(fs.list_trash().unwrap().len(), 2);

        let res = fs.empty_trash().unwrap();
        assert_eq!(res.inodes, 2);
        // Every visible trash entry is gone, and the internal async-staging
        // directory stays behind without being listed to clients.
        assert!(fs.list_trash().unwrap().is_empty());
        let children: Vec<String> = fs
            .list_options("/.Trash", ListOptions::default())
            .unwrap()
            .statuses
            .into_iter()
            .map(|child| child.name)
            .collect();
        assert!(
            children.is_empty(),
            "the staging dir must be hidden: {:?}",
            children
        );
        assert!(fs.get_block_locations("/dir/child.log").is_err());

        fs.create("/next.log", true).unwrap();
        fs.delete_with_mode("/next.log", false, DeleteMode::Default)
            .unwrap();
        assert_eq!(fs.list_trash().unwrap().len(), 1);
    }

    #[test]
    fn empty_trash_does_not_purge_foreign_children() {
        let fs = test_fs_with_trash("trash-empty-foreign");
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);

        fs.create("/keep.log", true).unwrap();
        fs.delete_with_mode("/keep.log", false, DeleteMode::Default)
            .unwrap();
        assert_eq!(fs.list_trash().unwrap().len(), 1);

        // A child whose name is not a trash entry name is not shown by
        // ListTrash, so EmptyTrash must leave it alone instead of deleting it
        // silently and without an undo path.
        let (foreign_path, _) = seed_trash_entry(&fs, "not-a-trash-entry");

        let res = fs.empty_trash().unwrap();
        assert_eq!(res.inodes, 1);
        assert!(fs.get_block_locations(&foreign_path).is_ok());
        let children = fs
            .list_options(trash::TRASH_ROOT, ListOptions::default())
            .unwrap();
        assert!(
            children
                .iter()
                .any(|child| child.name == "not-a-trash-entry"),
            "foreign child must survive EmptyTrash: {:?}",
            children.iter().map(|child| &child.name).collect::<Vec<_>>()
        );
    }

    #[test]
    fn empty_trash_purges_healthy_entries_when_one_entry_is_corrupt() {
        let fs = test_fs_with_trash("trash-empty-partial");
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);
        let worker_id = 100;
        let mut worker = WorkerInfo::default();
        worker.address.worker_id = worker_id;
        fs.add_test_worker(worker);

        fs.create("/good.log", true).unwrap();
        let block = fs
            .add_block(
                "/good.log",
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        let block_id = block.block.id;
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(worker_id))
            .unwrap();
        fs.complete_file(
            "/good.log",
            None,
            1,
            vec![CommitBlock {
                block_id,
                block_len: 1,
                locations: vec![BlockLocation::with_id(worker_id)],
            }],
            "",
            false,
            None,
        )
        .unwrap();
        fs.delete_with_mode("/good.log", false, DeleteMode::Default)
            .unwrap();

        fs.create("/broken.log", true).unwrap();
        fs.delete_with_mode("/broken.log", false, DeleteMode::Default)
            .unwrap();

        // Drop the store record of one trash entry so it can no longer be
        // resolved. Staging skips it instead of failing the sweep, and the
        // healthy entry must still be purged with its blocks released.
        let entries = fs.list_trash().unwrap();
        let broken_id = entries
            .iter()
            .find(|entry| entry.origin == "/broken.log")
            .unwrap()
            .status
            .id;
        let good_entry = entries
            .iter()
            .find(|entry| entry.origin == "/good.log")
            .unwrap()
            .path
            .clone();
        let fs_dir = fs.fs_dir.read();
        let mut batch = fs_dir.store.new_batch();
        batch.delete_inode(broken_id).unwrap();
        batch.commit().unwrap();
        drop(fs_dir);

        let res = fs.empty_trash().unwrap();
        assert_eq!(res.inodes, 1, "only the healthy entry is reclaimed");
        assert!(fs.get_block_locations("/good.log").is_err());
        assert!(
            !fs.exists(&good_entry).unwrap(),
            "the healthy entry must leave the recycle bin"
        );

        let cmds = fs
            .worker_manager
            .write()
            .block_map
            .handle_heartbeat(worker_id);
        let pending: HashSet<i64> = cmds
            .iter()
            .flat_map(|cmd| match cmd {
                WorkerCommand::DeleteBlock(cmd) => cmd.blocks.clone(),
            })
            .collect();
        assert!(
            pending.contains(&block_id),
            "block {block_id} was not queued for removal: {pending:?}"
        );
    }

    #[test]
    fn trash_namespace_is_reserved_for_creates() {
        let fs = test_fs("reserved-create");

        let err = fs.create("/.Trash/entry.log", true).unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        let err = fs.mkdir("/.Trash/entry-dir", true).unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        // Names that merely start with the reserved prefix are allowed.
        fs.mkdir("/.Trashy", true).unwrap();
    }

    #[test]
    fn trash_namespace_is_reserved_for_rename() {
        let fs = test_fs("reserved-rename");
        fs.mkdir("/data", true).unwrap();

        let err = fs
            .rename("/data", "/.Trash/moved", RenameFlags::empty())
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        let err = fs
            .rename("/.Trash", "/moved", RenameFlags::empty())
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);
    }

    #[test]
    fn trash_namespace_is_reserved_for_links() {
        let fs = test_fs("reserved-links");
        fs.create("/data.log", true).unwrap();

        let err = fs.link("/data.log", "/.Trash/link.log").unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        let err = fs
            .symlink("/data.log", "/.Trash/sym.log", false, 0o777)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);
    }

    #[test]
    fn trash_namespace_rejects_writes_but_allows_reads() {
        let fs = test_fs("reserved-write");
        fs.create("/data.log", true).unwrap();

        let err = fs
            .open_file(
                "/.Trash/new.log",
                CreateFileOpts::with_create(false),
                OpenFlags::new_create(),
            )
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        // Read-only lookups do not touch the reserved namespace guard.
        let err = fs.get_block_locations("/.Trash/absent.log").unwrap_err();
        assert!(matches!(err, FsError::FileNotFound(_)), "got {:?}", err);
    }

    #[test]
    fn open_file_exclusive_create_rejects_existing_file() {
        let fs = test_fs("open-exclusive-create");
        let flags = OpenFlags::new_create().set_exclusive(true);

        let created = fs.open_file("/data.log", CreateFileOpts::with_create(false), flags);
        assert!(
            created.is_ok(),
            "exclusive create of a new file must succeed"
        );

        // The file now exists, as if another client created it first.
        let reopened = fs.open_file("/data.log", CreateFileOpts::with_create(false), flags);
        assert!(matches!(reopened, Err(FsError::FileAlreadyExists(_))));

        // O_TRUNC does not get past the exclusive check either.
        let truncating = flags.set_overwrite(true);
        let reopened = fs.open_file("/data.log", CreateFileOpts::with_create(false), truncating);
        assert!(matches!(reopened, Err(FsError::FileAlreadyExists(_))));
    }

    #[test]
    fn trash_root_cannot_be_deleted() {
        let fs = test_fs("reserved-delete-root");

        let err = fs.delete(trash::TRASH_ROOT, true).unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);
    }

    #[test]
    fn trash_entries_remain_permanently_deletable() {
        let fs = test_fs("reserved-delete-entry");
        let (path, _) = seed_trash_entry(&fs, "entry.log");

        fs.delete(&path, false).unwrap();

        let err = fs.get_block_locations(&path).unwrap_err();
        assert!(matches!(err, FsError::FileNotFound(_)), "got {:?}", err);
    }

    #[test]
    fn trash_namespace_is_reserved_for_free_and_set_attr() {
        let fs = test_fs("reserved-free-attr");
        let (path, _) = seed_trash_entry(&fs, "entry.log");

        for (label, err) in [
            ("free entry", fs.free(&path, false).unwrap_err()),
            ("free root", fs.free(trash::TRASH_ROOT, true).unwrap_err()),
            (
                "set_attr entry",
                fs.set_attr(&path, SetAttrOptsBuilder::new().mode(0o600).build())
                    .unwrap_err(),
            ),
            (
                "set_attr root",
                fs.set_attr(
                    trash::TRASH_ROOT,
                    SetAttrOptsBuilder::new().mode(0o600).build(),
                )
                .unwrap_err(),
            ),
        ] {
            assert!(
                matches!(err, FsError::InvalidArgument(_)),
                "{}: got {:?}",
                label,
                err
            );
        }

        // Regular paths keep their previous behavior.
        fs.create("/data.log", true).unwrap();
        fs.set_attr("/data.log", SetAttrOptsBuilder::new().mode(0o600).build())
            .unwrap();
        fs.free("/data.log", false).unwrap();
    }

    #[test]
    fn trash_namespace_is_reserved_for_resize() {
        let fs = test_fs("reserved-resize");
        let (path, inode_id) = seed_trash_entry(&fs, "entry.log");

        let err = fs
            .resize(&path, FileAllocOpts::with_truncate(0))
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        // By-id requests may carry a stale path, so the live path is checked too.
        let err = fs
            .resize_by_id(
                "/data/stale.log",
                Some(inode_id),
                FileAllocOpts::with_truncate(0),
            )
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "got {:?}", err);

        let created = fs.create("/data.log", true).unwrap();
        let blocks = fs
            .resize_by_id(
                "/data.log",
                Some(created.id),
                FileAllocOpts::with_truncate(128),
            )
            .unwrap();
        assert_eq!(blocks.status.len, 128);
    }
    #[test]
    fn complete_file_settles_commit_reservation_through_entry_path() {
        let fs = test_fs("complete-file-settles");
        let capacity = 1 << 40;
        fs.add_test_worker(worker_with_status(
            1,
            WorkerStatus::Live,
            capacity,
            capacity,
        ));

        let created = fs.create("/settle/small.log", true).unwrap();
        let located = fs
            .add_block(
                "/settle/small.log",
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            created.block_size
        );

        let mut commit = CommitBlock::from(&located);
        commit.block_len = 4096;
        fs.complete_file(
            "/settle/small.log",
            None,
            4096,
            vec![commit],
            "client",
            false,
            None,
        )
        .unwrap();

        // The unused remainder is released on commit; only the written bytes
        // stay reserved until the heartbeat delta reclaims them.
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            4096
        );
    }

    #[test]
    fn add_block_settles_previous_commit_through_entry_path() {
        let fs = test_fs("add-block-settles");
        let capacity = 1 << 40;
        fs.add_test_worker(worker_with_status(
            1,
            WorkerStatus::Live,
            capacity,
            capacity,
        ));

        let created = fs.create("/settle/grow.log", true).unwrap();
        let client = ClientAddress::default();
        let first = fs
            .add_block(
                "/settle/grow.log",
                None,
                client.clone(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();

        let mut commit = CommitBlock::from(&first);
        commit.block_len = 4096;
        let second = fs
            .add_block(
                "/settle/grow.log",
                None,
                client,
                vec![commit],
                vec![],
                4096,
                Some(first.block.clone()),
            )
            .unwrap();
        assert_ne!(second.block.id, first.block.id);

        // The first block's reservation settles to its committed 4 KiB while
        // the new block holds a fresh full reservation.
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_bytes,
            created.block_size + 4096
        );
    }

    // Journal enabled in testing mode: entries stay on the writer's channel and
    // every journaled mutation emits a leader checkpoint.
    fn test_fs_snapshot_every_entry(name: &str) -> MasterFilesystem {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = true;
        conf.journal.leader_create_snapshot = Some(true);
        conf.journal.snapshot_entries = 1;
        conf.journal.snapshot_min_interval = curvine_runtime::common::DurationUnit::new(0);
        conf.master.trash_enabled = true;
        conf.master.meta_dir = Utils::test_sub_dir(format!(
            "master-fs-purge-snapshot/meta-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.journal.journal_dir = Utils::test_sub_dir(format!(
            "master-fs-purge-snapshot/journal-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
        fs.master_monitor
            .journal_ctl
            .set_state(curvine_raft::raft::RoleState::Leader);
        fs
    }

    // Regression: the leader checkpoint emitted while journaling a purge batch
    // must already exclude the purged inodes. Journaling before applying left
    // the victims in a checkpoint whose watermark covered the purge, so a
    // recovery from it resurrected metadata for released blocks.
    #[test]
    fn purge_checkpoint_excludes_the_purged_inodes() {
        use crate::master::fs::TrashPurger;
        use crate::master::journal::JournalEntry;
        use crate::master::meta::store::RocksInodeStore;

        let fs = test_fs_snapshot_every_entry("apply-before-log");
        let victim = fs.create("/data/victim.log", true).unwrap();
        fs.delete_with_mode("/data/victim.log", false, DeleteMode::Default)
            .unwrap();
        let entry = fs.list_trash().unwrap().remove(0);
        let writer = fs.fs_dir.read().journal_writer.clone();
        writer.take_entries();

        TrashPurger::new(fs.clone(), fs.master_monitor.clone())
            .purge_entry(&entry.path)
            .unwrap()
            .expect("leader");

        let entries = writer.take_entries();
        let purge_at = entries
            .iter()
            .position(|e| matches!(e, JournalEntry::TrashPurge(_)))
            .expect("purge must be journaled");
        let checkpoint = entries[purge_at..]
            .iter()
            .find_map(|e| match e {
                JournalEntry::Snapshot(s) => Some(s.dir.clone()),
                _ => None,
            })
            .expect("snapshot_entries = 1 emits a checkpoint after the purge record");

        // Open the checkpoint itself as a store (a separate scratch dir keeps its
        // own checkpoints away from the live DB).
        let mut db_conf = fs.conf.rocksdb.clone().set_dir(Utils::test_sub_dir(format!(
            "master-fs-purge-snapshot/open-{}",
            Utils::rand_str(6)
        )));
        db_conf.data_dir = checkpoint.clone();
        let store = RocksInodeStore::new(db_conf, false).unwrap();
        assert!(
            store.get_inode(victim.id).unwrap().is_none(),
            "checkpoint {} still holds purged inode {}",
            checkpoint,
            victim.id
        );
    }

    // `delete()` serves TTL eviction and quota, which count the inode's bytes as
    // reclaimed; it must bypass the recycle bin even when trash is enabled.
    #[test]
    fn delete_bypasses_the_recycle_bin_when_trash_is_enabled() {
        let fs = test_fs_with_trash("delete-skips-trash");
        fs.create("/data/ttl.log", true).unwrap();

        let res = fs.delete("/data/ttl.log", false).unwrap();

        assert!(!res.trashed, "delete() must not soft-delete");
        assert!(fs.list_trash().unwrap().is_empty());
        assert!(!fs.exists(trash::TRASH_ROOT).unwrap());
    }

    // `/.Trash/.pending` is master-owned staging: no client RPC may stat, list,
    // open, rename, restore or synchronously delete it.
    #[test]
    fn pending_staging_dir_is_not_addressable_by_clients() {
        let fs = test_fs_with_trash("pending-hidden");
        fs.create("/kept/k.log", true).unwrap();
        fs.delete_with_mode("/kept", true, DeleteMode::Default)
            .unwrap();
        fs.create("/victim/a.log", true).unwrap();
        fs.delete_with_mode("/victim", true, DeleteMode::AsyncPurge)
            .unwrap();
        let staged = fs.scan_pending_trash(16, None).unwrap().paths.remove(0);
        let staged_child = format!("{}/a.log", staged);

        for path in [
            trash::TRASH_PENDING_ROOT,
            staged.as_str(),
            staged_child.as_str(),
        ] {
            assert!(!fs.exists(path).unwrap(), "{} must not exist", path);
            assert_file_not_found_roundtrip(&fs.file_status(path).unwrap_err());
            assert_file_not_found_roundtrip(&fs.list_status(path).unwrap_err());
            assert_file_not_found_roundtrip(
                &fs.list_options(path, ListOptions::default()).unwrap_err(),
            );
            assert_file_not_found_roundtrip(&fs.get_block_locations(path).unwrap_err());
            assert_file_not_found_roundtrip(&fs.delete(path, true).unwrap_err());
            assert_file_not_found_roundtrip(
                &fs.delete_with_mode(path, true, DeleteMode::AsyncPurge)
                    .unwrap_err(),
            );
            assert!(fs.rename(path, "/moved", RenameFlags::empty()).is_err());
            assert!(fs.restore_trash(path, None, false).is_err());
        }

        // Listing the bin shows the restorable entry but never `.pending`.
        let names = |statuses: Vec<FileStatus>| -> Vec<String> {
            statuses.into_iter().map(|s| s.name).collect()
        };
        let listed = names(fs.list_status(trash::TRASH_ROOT).unwrap());
        assert_eq!(listed.len(), 1, "got {:?}", listed);
        assert!(!listed.iter().any(|n| n == trash::TRASH_PENDING_NAME));
        assert_eq!(
            fs.list_trash().unwrap().len(),
            1,
            "the soft-deleted subtree stays restorable"
        );
        let listed = names(
            fs.list_options(trash::TRASH_ROOT, ListOptions::default())
                .unwrap()
                .statuses,
        );
        assert_eq!(listed.len(), 1, "got {:?}", listed);
        let globbed = names(fs.glob_status("/.Trash/*").unwrap());
        assert!(
            globbed.iter().all(|n| n != "a.log"),
            "glob must not descend into .pending: {:?}",
            globbed
        );

        // The staged entry is still drained by the purger.
        assert_eq!(fs.scan_pending_trash(16, None).unwrap().paths.len(), 1);
    }

    // `/.Trash` can return a page shorter than `limit` after hiding staging
    // dirs, so `has_more` answers directly instead of letting clients infer the
    // end from the page length.
    #[test]
    fn list_options_reports_more_past_hidden_staging_dirs() {
        let fs = test_fs_with_trash("list-page-more");
        for i in 1..=25 {
            seed_trash_entry(&fs, &format!("1700000000000-{:02}", i));
        }
        {
            let mut fs_dir = fs.fs_dir.write();
            for staging in [trash::TRASH_PENDING_ROOT, trash::TRASH_PURGING_ROOT] {
                let inp = InodePath::resolve(fs_dir.root_ptr(), staging, &fs_dir.store).unwrap();
                fs_dir.mkdir(inp, MkdirOpts::with_create(false)).unwrap();
            }
        }

        let mut listed = Vec::new();
        let mut sizes = Vec::new();
        let mut more = Vec::new();
        let mut start_after = None;
        loop {
            let mut page = fs
                .list_options(
                    trash::TRASH_ROOT,
                    ListOptions {
                        limit: Some(10),
                        start_after: start_after.clone(),
                    },
                )
                .unwrap();
            assert!(
                !page
                    .iter()
                    .any(|s| s.name == trash::TRASH_PENDING_NAME
                        || s.name == trash::TRASH_PURGING_NAME),
                "staging dirs must stay hidden"
            );
            sizes.push(page.len());
            more.push(page.has_more);
            if page.is_empty() {
                break;
            }
            start_after = page.last().map(|s| s.name.clone());
            listed.extend(page.take().into_iter().map(|s| s.name));
            if !page.has_more {
                break;
            }
        }

        let expected: Vec<String> = (1..=25)
            .map(|i| format!("1700000000000-{:02}", i))
            .collect();
        assert_eq!(listed, expected);
        assert_eq!(
            sizes,
            vec![10, 10, 5],
            "over-fetch keeps the page full although both staging dirs were hidden"
        );
        assert_eq!(more, vec![true, true, false]);
    }

    // Over-fetching can return more visible entries than `limit` with nothing
    // behind them. The trimmed tail must surface as `has_more`, or a paging
    // client silently drops it.
    #[test]
    fn list_options_reports_more_when_over_fetched_page_is_trimmed() {
        let fs = test_fs_with_trash("list-page-trimmed");
        for i in 1..=12 {
            seed_trash_entry(&fs, &format!("1700000000000-{:02}", i));
        }

        let page = fs
            .list_options(
                trash::TRASH_ROOT,
                ListOptions {
                    limit: Some(10),
                    start_after: None,
                },
            )
            .unwrap();
        assert_eq!(page.len(), 10, "the over-fetched page is trimmed to limit");
        assert!(
            page.has_more,
            "the two trimmed entries must not look like the end"
        );

        let start_after = page.last().map(|s| s.name.clone());
        let page = fs
            .list_options(
                trash::TRASH_ROOT,
                ListOptions {
                    limit: Some(10),
                    start_after,
                },
            )
            .unwrap();
        assert_eq!(page.len(), 2);
        assert!(!page.has_more, "the trimmed tail is the last page");
    }

    // A page that exactly fills the directory ends the listing, so a client
    // that trusts `has_more` never issues an extra probe; a page shorter than
    // the directory reports the rest; a short final page ends it.
    #[test]
    fn list_options_reports_has_more_from_the_page() {
        let fs = test_fs_with_trash("list-options-has-more");
        {
            let mut fs_dir = fs.fs_dir.write();
            let dir = InodePath::resolve(fs_dir.root_ptr(), "/plain", &fs_dir.store).unwrap();
            fs_dir.mkdir(dir, MkdirOpts::with_create(true)).unwrap();
            for i in 0..5 {
                let inp =
                    InodePath::resolve(fs_dir.root_ptr(), format!("/plain/f-{}", i), &fs_dir.store)
                        .unwrap();
                fs_dir
                    .create_file(inp, CreateFileOpts::with_create(true))
                    .unwrap();
            }
        }

        let page = fs
            .list_options(
                "/plain",
                ListOptions {
                    limit: Some(2),
                    start_after: None,
                },
            )
            .unwrap();
        assert_eq!(page.len(), 2);
        assert!(page.has_more, "3 entries remain past the page");

        let page = fs
            .list_options(
                "/plain",
                ListOptions {
                    limit: Some(5),
                    start_after: None,
                },
            )
            .unwrap();
        assert_eq!(page.len(), 5);
        assert!(!page.has_more, "an exact final page ends the listing");

        let page = fs
            .list_options(
                "/plain",
                ListOptions {
                    limit: Some(8),
                    start_after: None,
                },
            )
            .unwrap();
        assert_eq!(page.len(), 5);
        assert!(!page.has_more, "a short final page ends the listing");

        let page = fs
            .list_options(
                "/plain",
                ListOptions {
                    limit: Some(2),
                    start_after: Some("f-3".to_string()),
                },
            )
            .unwrap();
        assert_eq!(page.len(), 1);
        assert!(!page.has_more, "the short page after f-3 is the last one");
    }

    // A blocking empty-trash owns `/.Trash/.pending` from the staging rename to
    // the drain that has to report its totals. The background purger must not
    // reclaim a staged entry in that window, otherwise the blocking caller
    // reports zeros for entries it accepted.
    #[test]
    fn background_purger_yields_to_a_blocking_empty_trash() {
        let fs = test_fs_with_trash("trash-drain-owner");
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);

        fs.create("/owned.log", true).unwrap();
        fs.delete_with_mode("/owned.log", false, DeleteMode::Default)
            .unwrap();

        // Stand in for a blocking empty-trash: it holds the pending directory
        // while it stages and drains.
        let guard = fs.lock_pending_drain();
        assert_eq!(fs.stage_trash_for_purge().unwrap(), 1);

        let purger =
            crate::master::fs::PendingTrashPurger::new(fs.clone(), fs.master_monitor.clone());
        assert_eq!(
            purger.drain_pending().unwrap(),
            Some((0, 0, 0)),
            "the background cycle must skip instead of stealing the entry"
        );
        assert_eq!(
            fs.scan_pending_trash(16, None).unwrap().paths.len(),
            1,
            "the staged entry is still there for the owner"
        );

        // Once the owner releases the directory the next cycle reclaims it.
        drop(guard);
        assert_eq!(purger.drain_pending().unwrap(), Some((1, 1, 0)));
        assert!(fs.scan_pending_trash(16, None).unwrap().paths.is_empty());
    }

    // A blocking empty cannot promise reclaimed totals once it is demoted, so it
    // must fail retryably instead of answering success with zero counts while
    // the accepted entries are still staged.
    #[test]
    fn blocking_empty_trash_fails_retryably_when_demoted() {
        let fs = test_fs_with_trash("trash-empty-demoted");
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);

        fs.create("/lost.log", true).unwrap();
        fs.delete_with_mode("/lost.log", false, DeleteMode::Default)
            .unwrap();

        // Accept the entries while still active, then lose leadership before the
        // drain can run.
        assert_eq!(fs.empty_trash0(false).unwrap().0, 1);
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Follower);

        let err = fs.empty_trash0(true).unwrap_err();
        assert!(
            matches!(err, FsError::NotLeaderMaster(_)),
            "a demoted master must not report a successful empty: {:?}",
            err
        );
        assert_eq!(
            fs.scan_pending_trash(16, None).unwrap().paths.len(),
            1,
            "the accepted entry stays staged for the next active master"
        );

        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);
        assert_eq!(fs.drain_pending_trash().unwrap().unwrap().inodes, 1);
    }

    fn first_block_fs(name: &str) -> MasterFilesystem {
        let fs = test_fs(name);
        let capacity = 1 << 30;
        fs.add_test_worker(worker_with_status(
            1,
            WorkerStatus::Live,
            capacity,
            capacity,
        ));
        fs
    }

    fn scheduled_bytes(fs: &MasterFilesystem) -> i64 {
        fs.worker_manager
            .read()
            .get_worker(1)
            .unwrap()
            .scheduled_bytes
    }

    fn close_opts(release_block_id: Option<i64>) -> CompleteFileOptions {
        CompleteFileOptions {
            release_block_id,
            ..Default::default()
        }
    }

    #[test]
    fn deleted_block_report_releases_canceled_file_reservation() {
        let fs = first_block_fs("deleted-block-reservation");
        let status = fs.create("/canceled.tmp", true).unwrap();
        let block = fs
            .alloc_first_block("/canceled.tmp", status.id, ClientAddress::default())
            .unwrap();
        let other = fs.create("/active.tmp", true).unwrap();
        fs.alloc_first_block("/active.tmp", other.id, ClientAddress::default())
            .unwrap();
        let report = || BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 1,
            full_report: false,
            total_len: 0,
            // Writer abort may have removed the block before DeleteBlock arrives.
            blocks: vec![BlockReportInfo::with_deleted(block.block.id, 0)],
        };

        fs.delete("/canceled.tmp", false).unwrap();
        assert!(!fs.has_pre_alloc(block.block.id));
        assert_eq!(scheduled_bytes(&fs), 2 * status.block_size);
        let before = fs.worker_manager.read().available_bytes();
        fs.block_report(report(), None).unwrap();
        assert_eq!(scheduled_bytes(&fs), status.block_size);
        assert_eq!(
            fs.worker_manager.read().available_bytes(),
            before + status.block_size
        );
        fs.block_report(report(), None).unwrap();
        assert_eq!(scheduled_bytes(&fs), status.block_size);
        assert!(fs.get_block_locations("/active.tmp").is_ok());
    }

    #[test]
    fn unwritten_first_block_is_released_on_close() {
        let fs = first_block_fs("first-block-release");
        let status = fs.create("/a.log", true).unwrap();
        let client = ClientAddress::default();

        let block = fs
            .alloc_first_block("/a.log", status.id, client.clone())
            .expect("empty file gets a first block");
        assert_eq!(block.block.len, 0);
        assert_eq!(block.locs.len(), 1);
        assert_eq!(scheduled_bytes(&fs), status.block_size);
        // The file already has block 0, so a retried create gets nothing new.
        assert!(fs.alloc_first_block("/a.log", status.id, client).is_none());

        fs.complete_file_with_opts(
            "/a.log",
            Some(status.id),
            0,
            vec![],
            "",
            close_opts(Some(block.block.id)),
            None,
        )
        .unwrap();

        let blocks = fs.get_block_locations("/a.log").unwrap();
        assert!(blocks.block_locs.is_empty());
        assert_eq!(blocks.status.len, 0);
        assert!(blocks.status.is_complete);
        assert_eq!(scheduled_bytes(&fs), 0, "reservation must be returned");
    }

    #[test]
    fn written_first_block_survives_a_release_request() {
        let fs = first_block_fs("first-block-written");
        let status = fs.create("/a.log", true).unwrap();
        let block = fs
            .alloc_first_block("/a.log", status.id, ClientAddress::default())
            .unwrap();
        let commit = CommitBlock {
            block_id: block.block.id,
            block_len: 10,
            locations: vec![BlockLocation::with_id(1)],
        };

        // The commit in the same request makes the block non-empty, so a
        // stale release id must not drop it.
        fs.complete_file_with_opts(
            "/a.log",
            Some(status.id),
            10,
            vec![commit],
            "",
            close_opts(Some(block.block.id)),
            None,
        )
        .unwrap();

        let blocks = fs.get_block_locations("/a.log").unwrap();
        assert_eq!(blocks.status.len, 10);
        assert_eq!(blocks.block_locs.len(), 1);
        assert_eq!(blocks.block_locs[0].block.id, block.block.id);
    }

    #[test]
    fn rejected_close_keeps_the_first_block() {
        let fs = first_block_fs("first-block-rejected");
        let status = fs.create("/a.log", true).unwrap();
        let block = fs
            .alloc_first_block("/a.log", status.id, ClientAddress::default())
            .unwrap();

        // len 5 with no committed data fails the length check.
        let err = fs.complete_file_with_opts(
            "/a.log",
            Some(status.id),
            5,
            vec![],
            "",
            close_opts(Some(block.block.id)),
            None,
        );
        assert!(err.is_err());

        let fs_dir = fs.fs_dir.read();
        let inode = MasterFilesystem::resolve_file_inode(&fs_dir, "/a.log", None).unwrap();
        let file = inode.as_file_ref().unwrap();
        assert_eq!(file.block_ids(), vec![block.block.id]);
        drop(fs_dir);
        assert_eq!(scheduled_bytes(&fs), status.block_size);
    }

    #[test]
    fn first_block_is_not_allocated_for_a_file_with_data() {
        let fs = first_block_fs("first-block-non-empty");
        let status = fs.create("/a.log", true).unwrap();
        let client = ClientAddress::default();
        let block = fs
            .add_block("/a.log", None, client.clone(), vec![], vec![], 0, None)
            .unwrap();
        let commit = CommitBlock {
            block_id: block.block.id,
            block_len: 10,
            locations: vec![BlockLocation::with_id(1)],
        };
        fs.complete_file("/a.log", None, 10, vec![commit], "", false, None)
            .unwrap();

        assert!(fs.alloc_first_block("/a.log", status.id, client).is_none());
    }

    #[test]
    fn first_block_without_workers_falls_back() {
        let fs = test_fs("first-block-no-worker");
        let status = fs.create("/a.log", true).unwrap();
        assert!(fs
            .alloc_first_block("/a.log", status.id, ClientAddress::default())
            .is_none());
        let blocks = fs.get_block_locations("/a.log").unwrap();
        assert!(blocks.block_locs.is_empty());
    }

    // A retried CreateFile (or a second creator) gets no first block and falls
    // back to AddBlock; the reused pending block must carry its workers.
    #[test]
    fn add_block_after_pre_allocation_returns_pending_workers() {
        let fs = first_block_fs("first-block-retry");
        let status = fs.create("/a.log", true).unwrap();
        let client = ClientAddress::default();
        let first = fs
            .alloc_first_block("/a.log", status.id, client.clone())
            .unwrap();
        assert!(fs
            .alloc_first_block("/a.log", status.id, client.clone())
            .is_none());

        let reused = fs
            .add_block("/a.log", Some(status.id), client, vec![], vec![], 0, None)
            .unwrap();
        assert_eq!(reused.block.id, first.block.id);
        assert_eq!(reused.locs.len(), 1, "pending block must keep its workers");
        assert_eq!(reused.locs[0].worker_id, 1);
        // Two writers now share the block, so the creator lost its release.
        assert!(!fs.has_pre_alloc(first.block.id));
    }

    // Writer A pre-allocates and never writes; writer B reopens the file and
    // takes block 0 through AssignWorker. A's close must not drop B's block.
    #[test]
    fn release_after_assign_worker_hand_off_keeps_the_block() {
        let fs = first_block_fs("first-block-assign-hand-off");
        let status = fs.create("/a.log", true).unwrap();
        let client = ClientAddress::default();
        let first = fs
            .alloc_first_block("/a.log", status.id, client.clone())
            .unwrap();

        // B sees block 0 without committed locations and assigns workers.
        fs.assign_worker_by_id(
            "/a.log",
            Some(status.id),
            first.block.clone(),
            client,
            vec![],
        )
        .unwrap();
        assert!(!fs.has_pre_alloc(first.block.id));

        // A closes with its release id.
        fs.complete_file_with_opts(
            "/a.log",
            Some(status.id),
            0,
            vec![],
            "",
            close_opts(Some(first.block.id)),
            None,
        )
        .unwrap();

        // B commits its data into the same block.
        let commit = CommitBlock {
            block_id: first.block.id,
            block_len: 10,
            locations: vec![BlockLocation::with_id(1)],
        };
        fs.complete_file("/a.log", Some(status.id), 10, vec![commit], "", false, None)
            .unwrap();
        let blocks = fs.get_block_locations("/a.log").unwrap();
        assert_eq!(blocks.status.len, 10);
        assert_eq!(blocks.block_locs[0].block.id, first.block.id);
    }

    #[test]
    fn release_after_add_block_hand_off_keeps_the_block() {
        let fs = first_block_fs("first-block-add-hand-off");
        let status = fs.create("/a.log", true).unwrap();
        let client = ClientAddress::default();
        let first = fs
            .alloc_first_block("/a.log", status.id, client.clone())
            .unwrap();
        fs.add_block("/a.log", Some(status.id), client, vec![], vec![], 0, None)
            .unwrap();

        fs.complete_file_with_opts(
            "/a.log",
            Some(status.id),
            0,
            vec![],
            "",
            close_opts(Some(first.block.id)),
            None,
        )
        .unwrap();
        let fs_dir = fs.fs_dir.read();
        let inode = MasterFilesystem::resolve_file_inode(&fs_dir, "/a.log", None).unwrap();
        assert_eq!(
            inode.as_file_ref().unwrap().block_ids(),
            vec![first.block.id]
        );
    }

    // Block A's reservation expires, block B is reserved on the same worker,
    // then A is released: B's reservation must stay.
    #[test]
    fn stale_release_does_not_subtract_a_newer_reservation() {
        let fs = first_block_fs("first-block-expired-release");
        let client = ClientAddress::default();
        let a = fs.create("/a.log", true).unwrap();
        let block_a = fs
            .alloc_first_block("/a.log", a.id, client.clone())
            .unwrap();

        // Expiry (or a full heartbeat reclaim) clears the window, the block
        // credits, and their running sum together.
        {
            let mut wm = fs.worker_manager.write();
            let worker = wm.worker_map.workers.get_mut(&1).unwrap();
            worker.scheduled_bytes = 0;
            worker.scheduled_since_ms = 0;
            worker.scheduled_blocks.clear();
            worker.scheduled_block_bytes = 0;
        }
        std::thread::sleep(std::time::Duration::from_millis(2));

        let b = fs.create("/b.log", true).unwrap();
        fs.alloc_first_block("/b.log", b.id, client).unwrap();
        assert_eq!(scheduled_bytes(&fs), b.block_size);

        fs.complete_file_with_opts(
            "/a.log",
            Some(a.id),
            0,
            vec![],
            "",
            close_opts(Some(block_a.block.id)),
            None,
        )
        .unwrap();
        // A's metadata is still dropped, but B keeps its reservation.
        let blocks = fs.get_block_locations("/a.log").unwrap();
        assert!(blocks.block_locs.is_empty());
        assert_eq!(scheduled_bytes(&fs), b.block_size);
    }

    // Writer B's OpenFile returns block 0 before B asks for its workers; A's
    // release in between must not drop the block B already holds.
    #[test]
    fn release_after_open_file_hand_off_keeps_the_block() {
        let fs = first_block_fs("first-block-open-hand-off");
        let status = fs.create("/a.log", true).unwrap();
        let client = ClientAddress::default();
        let first = fs
            .alloc_first_block("/a.log", status.id, client.clone())
            .unwrap();
        let opened = fs
            .open_file(
                "/a.log",
                CreateFileOpts::with_create(false),
                OpenFlags::new_write_only(),
            )
            .unwrap();
        assert_eq!(opened.block_locs[0].block.id, first.block.id);
        assert!(!fs.has_pre_alloc(first.block.id));

        fs.complete_file_with_opts(
            "/a.log",
            Some(status.id),
            0,
            vec![],
            "",
            close_opts(Some(first.block.id)),
            None,
        )
        .unwrap();
        let assigned = fs
            .assign_worker_by_id(
                "/a.log",
                Some(status.id),
                first.block.clone(),
                client,
                vec![],
            )
            .unwrap();
        assert_eq!(assigned.block.id, first.block.id);
        assert_eq!(assigned.locs[0].worker_id, 1);
    }

    #[test]
    fn commit_drops_the_release_registration() {
        let fs = first_block_fs("first-block-commit-forget");
        let status = fs.create("/a.log", true).unwrap();
        let block = fs
            .alloc_first_block("/a.log", status.id, ClientAddress::default())
            .unwrap();
        let commit = CommitBlock {
            block_id: block.block.id,
            block_len: 10,
            locations: vec![BlockLocation::with_id(1)],
        };
        fs.complete_file("/a.log", Some(status.id), 10, vec![commit], "", true, None)
            .unwrap();
        assert!(!fs.has_pre_alloc(block.block.id));
    }

    // #1864: the staging rename targets `.purging`, and the background purger
    // leaves an entry alone while the synchronous delete still owns it.
    #[test]
    fn purging_entry_is_staged_by_rename_and_skipped_while_in_flight() {
        use crate::master::fs::PendingTrashPurger;
        use crate::master::journal::JournalEntry;

        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.master.delete_stage_min_children = 2;
        conf.master.meta_dir =
            Utils::test_sub_dir(format!("master-fs-purging/meta-{}", Utils::rand_str(6)));
        conf.journal.journal_dir =
            Utils::test_sub_dir(format!("master-fs-purging/journal-{}", Utils::rand_str(6)));
        let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);
        fs.create("/victim/a", true).unwrap();
        fs.create("/victim/b", true).unwrap();
        fs.fs_dir.read().take_entries();

        // Stage without purging, as `delete_with_mode` does under its lock.
        let (_, staged) = {
            let mut fs_dir = fs.fs_dir.write();
            fs.delete_locked(&mut fs_dir, "/victim", true, DeleteMode::SkipTrash)
                .unwrap()
        };
        let staged = staged.expect("a directory at the cutoff is staged");
        assert!(trash::is_purging_entry_path(&staged), "got {}", staged);
        assert!(fs.is_purge_inflight(&staged));

        let entries = fs.fs_dir.read().take_entries();
        let rename = entries
            .iter()
            .find_map(|e| match e {
                JournalEntry::Rename(r) => Some(r),
                _ => None,
            })
            .expect("staging is journaled as a rename");
        assert_eq!(rename.src, "/victim");
        assert_eq!(rename.dst, staged);

        let purger = PendingTrashPurger::new(fs.clone(), fs.master_monitor.clone());
        assert_eq!(purger.drain_purging().unwrap().unwrap().0, 0);
        assert_eq!(
            fs.scan_purging_trash(16, None).unwrap().paths,
            vec![staged.clone()]
        );

        let mut res = DeleteResult::new();
        fs.finish_staged_delete(&staged, &mut res);
        assert_eq!(res.inodes, 2);
        assert!(!res.purge_pending);
        assert!(!fs.is_purge_inflight(&staged));
        assert!(fs.scan_purging_trash(16, None).unwrap().paths.is_empty());
    }

    // #1864 review: `.purging` adoption runs outside the `pending_drain` guard,
    // so a blocking empty-trash neither waits on nor skips a leftover staged
    // delete, and the `.pending` drain still yields to it.
    #[test]
    fn purging_drain_does_not_take_the_empty_trash_guard() {
        use crate::master::fs::PendingTrashPurger;

        let fs = {
            Master::init_test_metrics();
            let mut conf = ClusterConf::format();
            conf.testing = true;
            conf.journal.enable = false;
            conf.master.trash_enabled = true;
            conf.master.delete_stage_min_children = 2;
            conf.master.meta_dir = Utils::test_sub_dir(format!(
                "master-fs-purging-unguarded/meta-{}",
                Utils::rand_str(6)
            ));
            conf.journal.journal_dir = Utils::test_sub_dir(format!(
                "master-fs-purging-unguarded/journal-{}",
                Utils::rand_str(6)
            ));
            JournalSystem::fs_only_for_test(&conf).unwrap()
        };
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);
        fs.create("/victim/a", true).unwrap();
        fs.create("/victim/b", true).unwrap();
        fs.create("/owned.log", true).unwrap();
        fs.delete_with_mode("/owned.log", false, DeleteMode::Default)
            .unwrap();

        // A staged delete whose caller is gone: staged, then released without
        // purging, as after lost leadership.
        let (_, staged) = {
            let mut fs_dir = fs.fs_dir.write();
            fs.delete_locked(&mut fs_dir, "/victim", true, DeleteMode::SkipTrash)
                .unwrap()
        };
        let staged = staged.expect("staged");
        fs.purging_inflight.lock().remove(&staged);

        let guard = fs.lock_pending_drain();
        assert_eq!(fs.stage_trash_for_purge().unwrap(), 1);
        let purger = PendingTrashPurger::new(fs.clone(), fs.master_monitor.clone());

        assert_eq!(purger.drain_pending().unwrap(), Some((0, 0, 0)));
        assert_eq!(purger.drain_purging().unwrap(), Some((1, 2, 0)));
        assert!(fs.scan_purging_trash(16, None).unwrap().paths.is_empty());
        assert_eq!(fs.scan_pending_trash(16, None).unwrap().paths.len(), 1);
        drop(guard);
    }

    // #1864 review: every handle over one journal system must agree on which
    // `.purging` entries a synchronous delete owns, or a purger on one handle
    // could adopt an entry a delete on another handle is still reclaiming.
    #[test]
    fn with_js_shares_the_purging_inflight_set() {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.master.delete_stage_min_children = 2;
        conf.master.meta_dir =
            Utils::test_sub_dir(format!("master-fs-inflight/meta-{}", Utils::rand_str(6)));
        conf.journal.journal_dir =
            Utils::test_sub_dir(format!("master-fs-inflight/journal-{}", Utils::rand_str(6)));
        let js = JournalSystem::from_conf(&conf).unwrap();
        let staging = MasterFilesystem::with_js(&conf, &js);
        let observer = MasterFilesystem::with_js(&conf, &js);
        staging
            .master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);
        staging.create("/victim/a", true).unwrap();
        staging.create("/victim/b", true).unwrap();

        let (_, staged) = {
            let mut fs_dir = staging.fs_dir.write();
            staging
                .delete_locked(&mut fs_dir, "/victim", true, DeleteMode::SkipTrash)
                .unwrap()
        };
        let staged = staged.expect("a directory at the cutoff is staged");

        assert!(observer.is_purge_inflight(&staged));
        assert!(js.fs().is_purge_inflight(&staged));
        let purger = crate::master::fs::PendingTrashPurger::new(
            observer.clone(),
            observer.master_monitor.clone(),
        );
        assert_eq!(purger.drain_purging().unwrap().unwrap().0, 0);

        let mut res = DeleteResult::new();
        staging.finish_staged_delete(&staged, &mut res);
        assert_eq!(res.inodes, 2);
        assert!(!observer.is_purge_inflight(&staged));

        drop(staging);
        drop(observer);
        js.shutdown();
    }

    /// Filesystem with a 1ms legacy lock TTL, so "older than the TTL" needs no
    /// sleeping for minutes. `session_lock_lease` is the #1879 rollout gate.
    fn lock_test_fs(name: &str, session_lock_lease: bool) -> MasterFilesystem {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.lock_expire_time = "1ms".to_string();
        conf.master.client_session_lock_lease = session_lock_lease;
        conf.master.meta_dir = Utils::test_sub_dir(format!(
            "master-fs-lock-test/meta-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.journal.journal_dir = Utils::test_sub_dir(format!(
            "master-fs-lock-test/journal-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.master.init().unwrap();
        assert_eq!(conf.master.lock_expire_time_ms(), 1);
        assert_eq!(
            conf.master.client_session_lock_lease, session_lock_lease,
            "the test must run with the gate it asked for"
        );
        JournalSystem::fs_only_for_test(&conf).unwrap()
    }

    fn lock_for(client_id: &str, owner_id: u64, session_owned: bool) -> FileLock {
        FileLock {
            client_id: client_id.to_string(),
            owner_id,
            pid: 1,
            acquire_time: 0,
            lock_type: LockType::WriteLock,
            lock_flags: LockFlags::Plock,
            start: 0,
            end: 100,
            session_owned,
        }
    }

    #[test]
    fn session_owned_lock_survives_the_legacy_ttl_with_the_lease_policy_on() {
        let fs = lock_test_fs("session-lock-live", true);
        fs.create("/live-lock.log", true).unwrap();
        fs.set_lock("/live-lock.log", lock_for("session-client", 1, true))
            .unwrap();

        // Well past the 1ms legacy TTL.
        std::thread::sleep(std::time::Duration::from_millis(20));

        // Both the query and the mutating path must agree: the lock is still owned.
        let queried = fs
            .get_lock("/live-lock.log", lock_for("other-client", 2, true))
            .unwrap();
        assert_eq!(
            queried.map(|lock| lock.client_id),
            Some("session-client".to_string())
        );

        let conflict = fs
            .set_lock("/live-lock.log", lock_for("other-client", 2, true))
            .unwrap();
        let conflict = conflict.expect("a session-owned lock must not be stolen");
        assert_eq!(conflict.client_id, "session-client");
    }

    #[test]
    fn session_owned_lock_keeps_the_ttl_with_the_lease_policy_off() {
        let fs = lock_test_fs("session-lock-off", false);
        fs.create("/ttl-lock.log", true).unwrap();
        fs.set_lock("/ttl-lock.log", lock_for("session-client", 1, true))
            .unwrap();

        std::thread::sleep(std::time::Duration::from_millis(20));

        assert!(
            fs.set_lock("/ttl-lock.log", lock_for("other-client", 2, true))
                .unwrap()
                .is_none(),
            "with the gate off, session ownership must not change lock lifetime"
        );
    }

    #[test]
    fn legacy_lock_keeps_the_ttl_with_the_lease_policy_on() {
        let fs = lock_test_fs("legacy-lock-on", true);
        fs.create("/legacy-lock.log", true).unwrap();
        fs.set_lock("/legacy-lock.log", lock_for("legacy-client", 1, false))
            .unwrap();

        std::thread::sleep(std::time::Duration::from_millis(20));

        assert!(
            fs.set_lock("/legacy-lock.log", lock_for("other-client", 2, false))
                .unwrap()
                .is_none(),
            "pre-#1878 locks must keep the lock_expire_time behaviour"
        );
    }

    #[test]
    fn get_lock_does_not_reclaim_the_lock_it_reports_stale() {
        let fs = lock_test_fs("session-lock-getlk", true);
        fs.create("/getlk.log", true).unwrap();
        fs.set_lock("/getlk.log", lock_for("legacy-client", 1, false))
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));

        let conflict = fs
            .get_lock("/getlk.log", lock_for("other-client", 2, false))
            .unwrap();
        assert!(conflict.is_none(), "an expired lock is not a conflict");

        // F_GETLK must not have written: the stale entry is still stored, so the
        // next set_lock is the call that reclaims and journals it.
        let stored = {
            let fs_dir = fs.fs_dir.read();
            let inode_id = fs
                .resolve_path(&fs_dir, "/getlk.log")
                .unwrap()
                .get_last_inode()
                .unwrap()
                .id();
            fs_dir.store.get_locks(inode_id).unwrap()
        };
        assert_eq!(stored.to_vec().len(), 1, "a query must not write");

        assert!(fs
            .set_lock("/getlk.log", lock_for("other-client", 2, false))
            .unwrap()
            .is_none());
    }

    fn report(blocks: Vec<BlockReportInfo>) -> BlockReportList {
        BlockReportList {
            cluster_id: ClusterConf::default().cluster_id,
            worker_id: 1,
            full_report: false,
            total_len: blocks.len() as u64,
            report_id: 0,
            batch_index: None,
            blocks,
        }
    }

    fn floor(fs: &MasterFilesystem) -> i64 {
        fs.fs_dir.read().last_inode_id()
    }

    #[test]
    fn block_report_raises_inode_id_floor() {
        let fs = test_fs("block-report-floor");
        let before = floor(&fs);

        // A block whose embedded inode id was allocated before an old-format
        // checkpoint and deleted afterwards: neither the live tree nor the
        // replayed journal tail can recover it, only this report can.
        let stale_inode_id = before + 12345;
        let block_id = InodeId::create_block_id(stale_inode_id, 7).unwrap();
        fs.block_report(
            report(vec![BlockReportInfo::with_deleted(block_id, 4096)]),
            None,
        )
        .unwrap();

        assert!(
            floor(&fs) >= stale_inode_id,
            "expected floor >= {}, got {}",
            stale_inode_id,
            floor(&fs)
        );
    }

    #[test]
    fn full_block_report_does_not_register_evicted_writing_replica() {
        let fs = test_fs("full-block-report-evicted-writing");
        let file = fs.create("/degraded.bin", false).unwrap();
        let block_id = InodeId::create_block_id(file.id, 0).unwrap();

        // Worker 1 is the committed survivor; worker 2 was evicted mid-write
        // and still holds an unfinalized Writing replica.
        let mut w1 = WorkerInfo::default();
        w1.address.worker_id = 1;
        w1.address.hostname = "w1".into();
        w1.address.ip_addr = "127.0.0.1".into();
        w1.address.rpc_port = 9001;
        let mut w2 = WorkerInfo::default();
        w2.address.worker_id = 2;
        w2.address.hostname = "w2".into();
        w2.address.ip_addr = "127.0.0.1".into();
        w2.address.rpc_port = 9002;
        fs.add_test_worker(w1);
        fs.add_test_worker(w2);

        fs.block_report(
            BlockReportList {
                report_id: 1,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 1,
                full_report: false,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    64,
                )],
            },
            None,
        )
        .unwrap();

        fs.block_report(
            BlockReportList {
                report_id: 2,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 2,
                full_report: true,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Writing,
                    StorageType::Disk,
                    16,
                )],
            },
            None,
        )
        .unwrap();

        let locs = fs.fs_dir.read().get_block_locations(block_id).unwrap();
        let worker_ids: Vec<u32> = locs.iter().map(|l| l.worker_id).collect();
        assert_eq!(
            worker_ids,
            vec![1],
            "evicted Writing replica must not be re-advertised by full block report"
        );
    }

    #[test]
    fn block_report_below_inode_id_floor_does_not_lower_it() {
        let fs = test_fs("block-report-floor-below");
        // Leave headroom so the reported id stays a valid file id below the floor.
        for index in 0..3 {
            fs.mkdir(format!("/live-{index}"), false).unwrap();
        }
        let before = floor(&fs);
        assert!(before > ROOT_INODE_ID + 1, "need headroom below the floor");

        let block_id = InodeId::create_block_id(before - 1, 1).unwrap();
        fs.block_report(
            report(vec![BlockReportInfo::with_deleted(block_id, 4096)]),
            None,
        )
        .unwrap();
        assert_eq!(
            floor(&fs),
            before,
            "a report strictly below the floor must not lower it"
        );
    }

    #[test]
    fn block_report_at_inode_id_floor_keeps_it() {
        let fs = test_fs("block-report-floor-equal");
        let before = floor(&fs);

        let block_id = InodeId::create_block_id(before, 1).unwrap();
        fs.block_report(
            report(vec![BlockReportInfo::with_deleted(block_id, 4096)]),
            None,
        )
        .unwrap();
        assert_eq!(floor(&fs), before, "a report at the floor is a no-op");
    }

    #[test]
    fn foreign_cluster_report_is_rejected_before_raising_the_floor() {
        let fs = test_fs("block-report-foreign-cluster");
        let before = floor(&fs);
        let foreign = |blocks| BlockReportList {
            cluster_id: "another-cluster".into(),
            ..report(blocks)
        };

        // A foreign report cannot advance the floor...
        let stale_inode_id = before + 12345;
        let foreign_block = InodeId::create_block_id(stale_inode_id, 0).unwrap();
        assert!(fs
            .block_report(
                foreign(vec![BlockReportInfo::with_deleted(foreign_block, 4096)]),
                None
            )
            .is_err());
        assert_eq!(floor(&fs), before);

        // ...and a corrupt id in it cannot exhaust the allocator either.
        assert!(fs
            .block_report(foreign(vec![BlockReportInfo::with_deleted(-1, 4096)]), None)
            .is_err());
        assert_eq!(floor(&fs), before);

        // Allocation keeps working, so the exhausted-floor failure mode is gone.
        fs.mkdir("/after-foreign-report", false).unwrap();
    }

    #[test]
    fn trash_purge_batch_waits_for_the_term_start_noop() {
        // `test_fs` formats without a recycle bin, so enable it before the
        // delete that stages the entry this test purges.
        let mut fs = test_fs("purge-fence");
        let mut conf = (*fs.conf).clone();
        conf.trash_enabled = true;
        fs.conf = Arc::new(conf);

        fs.master_monitor.set_term_for_test(2);
        fs.master_monitor.set_applied_term_for_test(2);
        fs.create("/purged/a.log", true).unwrap();
        fs.delete_with_mode("/purged/a.log", false, DeleteMode::Default)
            .unwrap();
        let entry = fs.list_trash().unwrap().remove(0);
        let claimed = fs
            .claim_trash_entry_for_purge(&entry.path)
            .unwrap()
            .expect("leader")
            .expect("entry exists");

        // Elected for term 3 while the tail of term 2 is still unapplied: the
        // batch must not apply or journal against the stale namespace.
        fs.master_monitor.set_term_for_test(3);
        assert!(fs
            .purge_trash_batch(&claimed, std::slice::from_ref(&claimed))
            .unwrap()
            .is_none());
        assert_eq!(fs.scan_pending_trash(16, None).unwrap().paths.len(), 1);

        fs.master_monitor.set_applied_term_for_test(3);
        let applied = fs
            .purge_trash_batch(&claimed, std::slice::from_ref(&claimed))
            .unwrap();
        assert!(applied.is_some_and(|(inodes, _)| inodes > 0));
        assert!(fs.scan_pending_trash(16, None).unwrap().paths.is_empty());
    }
    #[tokio::test]
    async fn fs_list_rejects_file_paths() {
        let fs = test_fs("fs-list-file");
        fs.create("/data/report", true).unwrap();
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let params = HashMap::from([("path".to_string(), "/data/report".to_string())]);

        let response = crate::master::mount_http::fs_list(&fs, &mount_manager, &params).await;

        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    fn local_mount(root: &std::path::Path, cv_path: &str, mount_id: u32) -> MountInfo {
        MountInfo {
            cv_path: cv_path.to_string(),
            ufs_path: format!("file://{}", root.display()),
            mount_id,
            ..Default::default()
        }
    }

    #[test]
    fn mount_root_cannot_be_deleted_through_the_filesystem() {
        let fs = test_fs("mount-root-delete");
        fs.create("/mnt/data", true).unwrap();
        fs.fs_dir()
            .write()
            .unprotected_store_mount(local_mount(std::path::Path::new("/tmp"), "/mnt", 9))
            .unwrap();

        // `delete_with_mode` callers pass normalized paths (the Web API
        // normalizes before calling), so the mount-table lookup sees the same
        // spelling the mount was created with.
        let err = fs
            .delete_with_mode("/mnt", true, DeleteMode::Mounted)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "{err}");
        assert!(fs.exists("/mnt").unwrap());
        assert!(fs.exists("/mnt/data").unwrap());

        // Entries below the mount root stay deletable.
        let res = fs
            .delete_with_mode("/mnt/data", true, DeleteMode::Mounted)
            .unwrap();
        assert_eq!(res.inodes, 1);
    }

    async fn list_response(
        fs: &MasterFilesystem,
        mount_manager: &crate::master::mount::MountManager,
        path: &str,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        let params = HashMap::from([("path".to_string(), path.to_string())]);
        let response = crate::master::mount_http::fs_list(fs, mount_manager, &params).await;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn fs_list_merges_local_ufs_and_cached_entries() {
        let fs = test_fs("fs-list-merge");
        let root = std::env::temp_dir().join(format!("curvine-fs-list-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("local.txt"), b"abc").unwrap();
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        mount_manager
            .unprotected_add_mount(local_mount(&root, "/mnt", 7))
            .unwrap();
        fs.create("/mnt/cached.txt", true).unwrap();

        let (status, body) = list_response(&fs, &mount_manager, "/mnt").await;
        assert_eq!(status, axum::http::StatusCode::OK);
        let entries = body["entries"].as_array().unwrap();
        let local = entries
            .iter()
            .find(|entry| entry["name"] == "local.txt")
            .unwrap();
        let cached = entries
            .iter()
            .find(|entry| entry["name"] == "cached.txt")
            .unwrap();
        assert_eq!(local["source"], "ufs");
        assert_eq!(local["mount_id"], 7);
        assert_eq!(local["len"], 3);
        assert_eq!(cached["source"], "curvine");
        assert_eq!(cached["mount_id"], 7);

        let (status, _) = list_response(&fs, &mount_manager, "/missing").await;
        assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn mount_api_inherits_parent_settings_for_nested_ufs() {
        let fs = test_fs("mount-api-inherit");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root =
            std::env::temp_dir().join(format!("curvine-mount-inherit-{}", Utils::rand_str(8)));
        let sub = root.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        let mut parent = local_mount(&root, "/staging/parent", 10);
        parent
            .properties
            .insert("marker".to_string(), "parent".to_string());
        mount_manager.unprotected_add_mount(parent).unwrap();

        let body = crate::master::mount_http::MountBody {
            cv_path: "/staging/child".to_string(),
            ufs_path: format!("file://{}", sub.display()),
            write_type: Some("fs_mode".to_string()),
            access_mode: Some("read_write".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: None,
        };
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let table = mount_manager.get_mount_table().unwrap();
        let child = table
            .iter()
            .find(|m| m.cv_path == "/staging/child")
            .unwrap();
        assert_eq!(
            child.properties.get("marker").map(String::as_str),
            Some("parent")
        );

        let probe =
            curvine_fs_api::Path::from_str(format!("file://{}/file", sub.display())).unwrap();
        let found = mount_manager.get_mount_info(&probe).unwrap().unwrap();
        assert_eq!(found.cv_path, "/staging/child");
    }

    #[tokio::test]
    async fn mount_api_normalizes_ufs_path() {
        let fs = test_fs("mount-api-ufs-normalize");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-mount-ufs-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();
        let body = crate::master::mount_http::MountBody {
            cv_path: "/staging/ufs-normalize".to_string(),
            ufs_path: format!("file://{}/", root.display()),
            write_type: Some("fs_mode".to_string()),
            access_mode: Some("read_write".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: None,
        };

        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let table = mount_manager.get_mount_table().unwrap();
        let stored = table
            .iter()
            .find(|m| m.cv_path == "/staging/ufs-normalize")
            .unwrap();
        assert_eq!(
            stored.ufs_path.trim_end_matches('/'),
            format!("file://{}", root.display())
        );
    }

    #[test]
    fn raw_ufs_mount_uri_is_canonicalized_before_storage() {
        let fs = test_fs("mount-raw-ufs-uri");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let opts = MountOptions::builder()
            .add_property("s3.endpoint_url", "http://s3.example.com")
            .add_property("s3.region_name", "us-east-1")
            .add_property("s3.credentials.access", "access-key")
            .add_property("s3.credentials.secret", "secret-key")
            .build();

        mount_manager
            .mount(None, "/raw-ufs", "S3://Bucket/Key", &opts)
            .unwrap();

        let stored = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/raw-ufs")
            .unwrap();
        assert_eq!(stored.ufs_path, "s3://Bucket/Key");

        let base = curvine_fs_api::Path::from_str("S3://Bucket/Key").unwrap();
        let found = mount_manager.get_mount_info(&base).unwrap().unwrap();
        assert_eq!(found.cv_path, "/raw-ufs");

        let below = curvine_fs_api::Path::from_str("S3://Bucket/Key/Object").unwrap();
        let found = mount_manager.get_mount_info(&below).unwrap().unwrap();
        assert_eq!(found.cv_path, "/raw-ufs");

        let err = mount_manager
            .mount(None, "/raw-ufs-dup", "s3://Bucket/Key", &opts)
            .unwrap_err();
        assert!(err.to_string().contains("already exists"), "{err}");

        let restored = crate::master::mount::MountManager::new(fs.clone());
        restored.restore().unwrap();
        let found = restored.get_mount_info(&below).unwrap().unwrap();
        assert_eq!(found.cv_path, "/raw-ufs");
    }

    #[tokio::test]
    async fn mount_api_defaults_write_cache_by_mode() {
        let fs = test_fs("mount-api-defaults");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-mount-api-{}", Utils::rand_str(8)));
        let cache_root =
            std::env::temp_dir().join(format!("curvine-mount-api-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&cache_root).unwrap();

        let body = crate::master::mount_http::MountBody {
            cv_path: "/staging/fs".to_string(),
            ufs_path: format!("file://{}", root.display()),
            write_type: Some("fs_mode".to_string()),
            access_mode: Some("read_write".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: None,
        };
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let body = crate::master::mount_http::MountBody {
            cv_path: "/staging/cache".to_string(),
            ufs_path: format!("file://{}", cache_root.display()),
            write_type: Some("cache_mode".to_string()),
            access_mode: Some("read_write".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: None,
        };
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let table = mount_manager.get_mount_table().unwrap();
        let fs_mode = table.iter().find(|m| m.cv_path == "/staging/fs").unwrap();
        let cache_mode = table
            .iter()
            .find(|m| m.cv_path == "/staging/cache")
            .unwrap();
        assert!(!fs_mode.write_cache);
        assert!(cache_mode.write_cache);
    }

    #[tokio::test]
    async fn mount_api_rejects_a_body_without_a_ufs_path() {
        let fs = test_fs("mount-api-no-ufs");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());

        let body: crate::master::mount_http::MountBody =
            serde_json::from_str(r#"{"cv_path":"/staging/x"}"#).unwrap();
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("ufs_path is required"));
    }

    #[test]
    fn path_bind_view_checks_track_view_lifecycle() {
        let fs = test_fs("bind-view-fast-path");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-fast-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(None, "/data", &format!("file://{}", root.display()), &opts)
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;
        assert!(!fs.mount_table.path_is_under_bind_view("/view/f"));
        assert!(fs.mount_table.path_is_under_bind_view("/data/"));
        assert!(fs.mount_table.path_is_under_bind_view("/data//f"));
        assert!(fs
            .mount_table
            .path_is_under_bind_view("cv://cluster/data/f"));

        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        let too_long = "x".repeat(9000);
        let err = mount_manager
            .bind_mount("/too-long", source_id, &too_long, &view_opts)
            .unwrap_err();
        assert!(err.to_string().contains("limit"), "{err}");

        mount_manager
            .bind_mount("/view", source_id, "", &view_opts)
            .unwrap();
        assert!(fs.mount_table.path_is_under_bind_view("/view/f"));
        assert!(fs.mount_table.path_is_under_bind_view("/view"));
        assert!(fs.mount_table.path_is_under_bind_view("/view/a/b/c"));
        assert!(!fs.mount_table.path_is_under_bind_view("/data/f"));
        assert!(!fs.mount_table.path_is_under_bind_view("/viewer/f"));
        let parsed = curvine_fs_api::Path::from_str("/view/f").unwrap();
        let (canonical, view) = fs.mount_table.canonical_cv_path(&parsed).unwrap();
        assert_eq!(canonical, "/data/f");
        assert!(view.is_some());

        let update_opts = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .add_property("rotate", "1")
            .build();
        mount_manager
            .mount(None, "/data", "", &update_opts)
            .unwrap();
        assert!(fs.mount_table.path_is_under_bind_view("/view/f"));
        let (canonical, view) = fs.mount_table.canonical_cv_path(&parsed).unwrap();
        assert_eq!(canonical, "/data/f");
        assert!(view.is_some());

        mount_manager.umount("/view").unwrap();
        assert!(!fs.mount_table.path_is_under_bind_view("/view/f"));
        let (canonical, view) = fs.mount_table.canonical_cv_path(&parsed).unwrap();
        assert_eq!(canonical, "/view/f");
        assert!(view.is_none());
        mount_manager.umount("/data").unwrap();
    }

    #[test]
    fn non_plain_paths_keep_resolving_without_bind_views() {
        let fs = test_fs("non-plain-no-bind");
        fs.mkdir("/data", true).unwrap();
        fs.create("/data/f", false).unwrap();
        assert!(fs.mount_table.path_is_under_bind_view("/data/"));
        let fs_dir = fs.fs_dir.read();
        assert_eq!(
            fs.resolve_path(&fs_dir, "/data/").unwrap().canonical_path(),
            "/data"
        );
        assert_eq!(
            fs.resolve_path(&fs_dir, "/data//f")
                .unwrap()
                .canonical_path(),
            "/data/f"
        );
        assert_eq!(
            fs.resolve_path(&fs_dir, "cv://cluster/data/f")
                .unwrap()
                .canonical_path(),
            "/data/f"
        );
    }

    #[tokio::test]
    async fn mount_api_creates_read_only_bind_view() {
        let fs = test_fs("mount-api-bind");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-mount-bind-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let body = crate::master::mount_http::MountBody {
            cv_path: "/data".to_string(),
            ufs_path: format!("file://{}", root.display()),
            write_type: Some("cache_mode".to_string()),
            access_mode: Some("read_write".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: None,
        };
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|mnt| mnt.cv_path == "/data")
            .unwrap()
            .mount_id;

        let body = crate::master::mount_http::MountBody {
            cv_path: "/view".to_string(),
            ufs_path: String::new(),
            write_type: None,
            access_mode: Some("read_only".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: Some("/data".to_string()),
        };
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let view = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|mnt| mnt.cv_path == "/view")
            .unwrap();
        assert_eq!(view.bind_of, Some(source_id));
        assert!(view.access_mode.is_read_only());

        let err = fs.create("/view/f", true).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::ReadOnly));
    }

    #[tokio::test]
    async fn mount_api_creates_subdirectory_bind_view() {
        let fs = test_fs("mount-api-bind-sub");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root =
            std::env::temp_dir().join(format!("curvine-mount-bind-sub-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let body = crate::master::mount_http::MountBody {
            cv_path: "/data".to_string(),
            ufs_path: format!("file://{}", root.display()),
            write_type: Some("cache_mode".to_string()),
            access_mode: Some("read_write".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: None,
        };
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;

        let body = crate::master::mount_http::MountBody {
            cv_path: "/view".to_string(),
            ufs_path: String::new(),
            write_type: None,
            access_mode: Some("read_only".to_string()),
            write_cache: None,
            auto_cache: None,
            ttl_ms: None,
            bind_source: Some("/data/sub/".to_string()),
        };
        let response = crate::master::mount_http::mount_add(&mount_manager, body).await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(status, axum::http::StatusCode::OK);
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["bind_of"].as_u64(), Some(u64::from(source_id)));
        assert_eq!(value["bind_sub_path"], "sub");
        assert_eq!(value["source_cv_path"], "/data/sub");

        let view = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/view")
            .unwrap();
        assert_eq!(view.bind_of, Some(source_id));
        assert_eq!(view.bind_sub_path.as_deref(), Some("sub"));
        assert_eq!(view.ufs_path, format!("file://{}/sub", root.display()));
        let parsed = curvine_fs_api::Path::from_str("/view/x").unwrap();
        let (canonical, _) = fs.mount_table.canonical_cv_path(&parsed).unwrap();
        assert_eq!(canonical, "/data/sub/x");

        mount_manager.umount("/view").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    #[test]
    fn bind_subdirectory_view_shares_the_source_inode_tree() {
        let fs = test_fs("bind-subdir-view");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-sub-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let rw = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(None, "/data", &format!("file://{}", root.display()), &rw)
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;

        fs.mkdir("/data/ds", true).unwrap();
        let created = fs.create("/data/ds/f", true).unwrap();

        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/view", source_id, "ds", &view_opts)
            .unwrap();

        let view = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/view")
            .unwrap();
        assert_eq!(view.bind_sub_path.as_deref(), Some("ds"));
        assert_eq!(
            view.ufs_path,
            format!("file://{}/ds", root.display()),
            "the view stores the resolved UFS subdirectory"
        );

        // The view owns no inode subtree: `/view/f` resolves into `/data/ds/f`
        // and displays as the path the caller used.
        let parsed = curvine_fs_api::Path::from_str("/view/f").unwrap();
        let direct = fs.mount_table.resolve_view(&parsed).unwrap().unwrap();
        assert_eq!(direct.view_path, "/view");
        assert_eq!(direct.source_path, "/data/ds");
        let (canonical, resolved) = fs.mount_table.canonical_cv_path(&parsed).unwrap();
        assert_eq!(canonical, "/data/ds/f");
        let resolved = resolved.unwrap();
        assert_eq!(resolved.view_path, "/view");
        assert_eq!(resolved.source_path, "/data/ds");

        let via_view = fs.file_status("/view/f").unwrap();
        assert_eq!(via_view.id, created.id, "view and source share the inode");
        assert_eq!(via_view.path, "/view/f");

        // A create through the view lands in the source subtree.
        let through_view = fs.create("/view/g", true).unwrap();
        assert_eq!(fs.file_status("/data/ds/g").unwrap().id, through_view.id);

        // Root binding still maps the entire source tree.
        mount_manager
            .bind_mount("/root-view", source_id, "", &view_opts)
            .unwrap();
        let parsed = curvine_fs_api::Path::from_str("/root-view/ds/f").unwrap();
        let (canonical, resolved) = fs.mount_table.canonical_cv_path(&parsed).unwrap();
        assert_eq!(canonical, "/data/ds/f");
        assert_eq!(resolved.unwrap().source_path, "/data");
        assert_eq!(fs.file_status("/root-view/ds/f").unwrap().id, created.id);

        // A subdirectory need not exist yet, but an existing non-directory is
        // refused.
        mount_manager
            .bind_mount("/missing-view", source_id, "not/yet", &view_opts)
            .unwrap();
        // The sub path survives the persisted record and its UFS root must
        // still agree with the source after restore.
        let restored = crate::master::mount::MountManager::new(fs.clone());
        restored.restore().unwrap();
        let restored_view = restored
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/view")
            .unwrap();
        assert_eq!(restored_view.bind_sub_path.as_deref(), Some("ds"));
        assert_eq!(
            restored_view.ufs_path,
            format!("file://{}/ds", root.display())
        );

        fs.create("/data/plain-file", true).unwrap();
        let err = mount_manager
            .bind_mount("/bad-view", source_id, "plain-file", &view_opts)
            .unwrap_err();
        assert!(err.to_string().contains("not a directory"), "{err}");

        // A view may not contain its own source prefix.
        let err = mount_manager
            .bind_mount("/data/ds/self", source_id, "ds/self", &view_opts)
            .unwrap_err();
        assert!(err.to_string().contains("inside its source"), "{err}");

        mount_manager.umount("/missing-view").unwrap();
        mount_manager.umount("/root-view").unwrap();
        mount_manager.umount("/view").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    /// The names of a listing, in the order of the page.
    fn listed_names(statuses: &[FileStatus]) -> Vec<String> {
        statuses.iter().map(|status| status.name.clone()).collect()
    }

    /// A bind view is a mount-table entry, not a child of its parent in the inode tree, so a
    /// literal listing of the parent has to add it from the mount table. `/` lists the view once,
    /// with the view's display path and the source's inode; the source's parent lists neither.
    #[test]
    fn a_bind_view_appears_in_the_listing_of_its_parent() {
        let fs = test_fs("bind-view-listing");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-list-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let source_opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(
                None,
                "/data",
                &format!("file://{}", root.display()),
                &source_opts,
            )
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;
        fs.mkdir("/data/ds", true).unwrap();
        fs.create("/data/ds/f", true).unwrap();

        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/view", source_id, "ds", &view_opts)
            .unwrap();

        let listed = fs.list_status("/").unwrap();
        let views: Vec<&FileStatus> = listed.iter().filter(|s| s.name == "view").collect();
        assert_eq!(views.len(), 1, "{}", listed_names(&listed).join(","));
        let view = views[0];
        assert!(view.is_dir);
        assert_eq!(view.path, "/view");
        assert_eq!(
            view.id,
            fs.file_status("/data/ds").unwrap().id,
            "the entry carries the source's inode"
        );

        // The source's parent does not gain a second name for the view.
        let source_listing = fs.list_status("/data").unwrap();
        assert!(
            !listed_names(&source_listing)
                .iter()
                .any(|name| name == "view"),
            "{}",
            listed_names(&source_listing).join(",")
        );
        // The view lists its source's children.
        assert_eq!(listed_names(&fs.list_status("/view").unwrap()), ["f"]);

        // Paged listings add it the same way, and it is only listed once.
        let page = fs.list_options("/", ListOptions::default()).unwrap();
        assert_eq!(page.statuses.iter().filter(|s| s.name == "view").count(), 1);

        mount_manager.umount("/view").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    /// A view whose source subdirectory nothing has materialized yet still has to be listed: the
    /// entry comes from the mount table alone, as a directory the client numbers itself, and the
    /// listing never asks the UFS.
    #[test]
    fn a_bind_view_over_an_unmaterialized_source_is_listed() {
        let fs = test_fs("bind-view-listing-cold");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-cold-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let source_opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(
                None,
                "/data",
                &format!("file://{}", root.display()),
                &source_opts,
            )
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;

        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/cold-view", source_id, "not/yet", &view_opts)
            .unwrap();

        let listed = fs.list_status("/").unwrap();
        let view = listed
            .iter()
            .find(|status| status.name == "cold-view")
            .unwrap_or_else(|| panic!("{}", listed_names(&listed).join(",")));
        assert!(view.is_dir);
        assert_eq!(view.path, "/cold-view");
        assert_eq!(view.id, 0, "no inode tree entry exists yet");

        mount_manager.umount("/cold-view").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    /// A view is paged with the other entries: every name appears once, in order, and `has_more`
    /// closes only after the last page.
    #[test]
    fn a_bind_view_is_paged_with_its_siblings() {
        let fs = test_fs("bind-view-listing-pages");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-page-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let source_opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(
                None,
                "/data",
                &format!("file://{}", root.display()),
                &source_opts,
            )
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;
        fs.mkdir("/data/ds", true).unwrap();

        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/view", source_id, "ds", &view_opts)
            .unwrap();
        fs.mkdir("/aaa", true).unwrap();
        fs.mkdir("/zzz", true).unwrap();

        let expected = listed_names(&fs.list_status("/").unwrap());
        let mut paged = Vec::new();
        let mut start_after = None;
        loop {
            let page = fs
                .list_options(
                    "/",
                    ListOptions {
                        limit: Some(2),
                        start_after: start_after.clone(),
                    },
                )
                .unwrap();
            assert!(page.statuses.len() <= 2);
            for status in &page.statuses {
                paged.push(status.name.clone());
            }
            if !page.has_more {
                break;
            }
            start_after = paged.last().cloned();
        }
        assert_eq!(paged, expected, "the pages add up to the full listing");
        assert!(expected.iter().any(|name| name == "view"));

        // `start_after` past the view skips it, as it skips every other entry.
        let after_view = fs
            .list_options(
                "/",
                ListOptions {
                    limit: Some(1),
                    start_after: Some("view".to_string()),
                },
            )
            .unwrap();
        assert_eq!(
            after_view
                .statuses
                .first()
                .map(|status| status.name.as_str()),
            Some("zzz")
        );

        mount_manager.umount("/view").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    #[test]
    fn bind_subdirectory_view_guards_its_source_root() {
        let fs = test_fs("bind-source-guard");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-src-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let source_opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(
                None,
                "/data",
                &format!("file://{}", root.display()),
                &source_opts,
            )
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;
        fs.mkdir("/data/ds", true).unwrap();
        fs.create("/data/ds/f", true).unwrap();

        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/view", source_id, "ds", &view_opts)
            .unwrap();

        // The root path is an ancestor of every source root.
        assert_eq!(
            fs.mount_table.bind_view_source_ancestor("/").unwrap(),
            Some("/view".to_string())
        );

        // A lookalike sibling is neither the source root nor below it.
        fs.mkdir("/data/dsx", true).unwrap();
        fs.delete("/data/dsx", true).unwrap();

        // A same-path rename is a no-op even for a view source root (S1).
        assert!(!fs
            .rename("/data/ds", "/data/ds", RenameFlags::empty())
            .unwrap());

        let err = fs.delete("/data/ds", true).unwrap_err();
        assert!(
            err.to_string().contains("source of bind view /view"),
            "{err}"
        );
        assert!(fs.exists("/data/ds").unwrap());
        let err = fs
            .rename("/data/ds", "/data/ds2", RenameFlags::empty())
            .unwrap_err();
        assert!(
            err.to_string().contains("source of bind view /view"),
            "{err}"
        );
        let err = fs
            .rename("/data", "/data2", RenameFlags::empty())
            .unwrap_err();
        assert!(
            err.to_string().contains("source of bind view /view"),
            "{err}"
        );

        // Descendants of the source root stay mutable.
        fs.mkdir("/data/ds/sub", true).unwrap();
        fs.rename("/data/ds/sub", "/data/ds/sub2", RenameFlags::empty())
            .unwrap();
        assert!(fs.file_status("/data/ds/sub2").is_ok());
        fs.delete("/data/ds/sub2", true).unwrap();

        // Root views are unchanged: their source is the mount root, so a child
        // delete/rename stays allowed (the mount root itself is still guarded
        // by `is_mount_root`).
        mount_manager
            .bind_mount("/root-view", source_id, "", &view_opts)
            .unwrap();
        fs.mkdir("/data/other", true).unwrap();
        fs.delete("/data/other", true).unwrap();

        // Unmounting the subdirectory view releases the source root.
        mount_manager.umount("/view").unwrap();
        fs.delete("/data/ds", true).unwrap();
        assert!(fs.file_status("/data/ds").is_err());

        mount_manager.umount("/root-view").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    #[test]
    fn bind_source_guard_sees_descendant_behind_sibling_root() {
        let fs = test_fs("bind-source-sibling");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-sib-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let source_opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(
                None,
                "/data",
                &format!("file://{}", root.display()),
                &source_opts,
            )
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;
        fs.mkdir("/data/ds", true).unwrap();
        fs.mkdir("/data/ds/child", true).unwrap();
        fs.mkdir("/data/ds-old", true).unwrap();

        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        // `/data/ds-old` sorts before `/data/ds/child`, so the first root at or
        // after `/data/ds` is the sibling and hides the descendant root.
        mount_manager
            .bind_mount("/view-old", source_id, "ds-old", &view_opts)
            .unwrap();
        mount_manager
            .bind_mount("/view-child", source_id, "ds/child", &view_opts)
            .unwrap();

        let err = fs.delete("/data/ds", true).unwrap_err();
        assert!(err.to_string().contains("bind view /view-child"), "{err}");
        assert!(fs.exists("/data/ds").unwrap());
        let err = fs
            .rename("/data/ds", "/data/ds2", RenameFlags::empty())
            .unwrap_err();
        assert!(err.to_string().contains("bind view /view-child"), "{err}");
        let err = fs.delete("/data/ds-old", true).unwrap_err();
        assert!(err.to_string().contains("bind view /view-old"), "{err}");

        mount_manager.umount("/view-old").unwrap();
        mount_manager.umount("/view-child").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    #[test]
    fn trash_restore_cannot_replace_a_bind_source_root() {
        let fs = test_fs_with_trash("bind-trash-source");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-trash-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let mount_opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(
                None,
                "/data",
                &format!("file://{}", root.display()),
                &mount_opts,
            )
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;

        fs.mkdir("/data/ds", true).unwrap();
        fs.create("/data/ds/keep", true).unwrap();
        let source_id_before = fs.file_status("/data/ds").unwrap().id;
        let view_opts = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/view", source_id, "ds", &view_opts)
            .unwrap();

        // A restore *inside* the source root is not the source root itself.
        fs.mkdir("/elsewhere/child", true).unwrap();
        fs.delete_with_mode("/elsewhere/child", true, DeleteMode::Default)
            .unwrap();
        let child_entry = fs
            .list_trash()
            .unwrap()
            .into_iter()
            .find(|entry| entry.origin == "/elsewhere/child")
            .unwrap();
        let restored_child = fs
            .restore_trash(&child_entry.path, Some("/data/ds/restored-child"), false)
            .unwrap();
        assert_eq!(restored_child.dst, "/data/ds/restored-child");

        fs.mkdir("/elsewhere/replacement", true).unwrap();
        fs.delete_with_mode("/elsewhere/replacement", true, DeleteMode::Default)
            .unwrap();
        let entry = fs
            .list_trash()
            .unwrap()
            .into_iter()
            .find(|entry| entry.origin == "/elsewhere/replacement")
            .unwrap();

        let err = fs
            .restore_trash(&entry.path, Some("/data/ds"), true)
            .unwrap_err();
        assert!(
            err.to_string().contains("source of bind view /view"),
            "{err}"
        );
        assert_eq!(fs.file_status("/data/ds").unwrap().id, source_id_before);
        assert!(fs.exists("/data/ds/keep").unwrap());
        assert!(fs
            .list_trash()
            .unwrap()
            .iter()
            .any(|trashed| trashed.path == entry.path));

        // Once the view is gone, the same overwrite restore is allowed and
        // replaces the old source root. Empty it first: rename-with-replace
        // does not overwrite a non-empty directory.
        mount_manager.umount("/view").unwrap();
        fs.delete("/data/ds/keep", true).unwrap();
        fs.delete("/data/ds/restored-child", true).unwrap();
        let restored = fs
            .restore_trash(&entry.path, Some("/data/ds"), true)
            .unwrap();
        assert_eq!(restored.dst, "/data/ds");
        assert_ne!(fs.file_status("/data/ds").unwrap().id, source_id_before);
        assert!(!fs.exists("/data/ds/keep").unwrap());

        mount_manager.umount("/data").unwrap();
    }

    #[test]
    fn bind_view_ufs_consistency_is_enforced_on_add_replay_and_restore() {
        let fs = test_fs("bind-ufs-consistency");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-ufs-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(None, "/data", &format!("file://{}", root.display()), &opts)
            .unwrap();
        let source = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap();

        let view_opts = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .build();
        let mut bad =
            MountInfo::to_bind_info(&source, 90_001, "/bad-view", "ds", &view_opts).unwrap();
        // `bind_sub_path = "ds"` promises root/ds, but this record says root.
        bad.ufs_path = source.ufs_path.clone();

        // add_bind_mount's own check, not the manager's pre-validation.
        let err = fs.mount_table.add_bind_mount(bad.clone()).unwrap_err();
        assert!(err.to_string().contains("implies"), "{err}");

        // Journal replay path.
        let err = mount_manager
            .unprotected_add_bind_mount(bad.clone())
            .unwrap_err();
        assert!(err.to_string().contains("implies"), "{err}");

        // Restore path: persist the bad row and start a fresh manager.
        fs.fs_dir
            .write()
            .store_bind_mount(bad.clone(), false)
            .unwrap();
        let restored = crate::master::mount::MountManager::new(fs.clone());
        let err = restored.restore().unwrap_err();
        assert!(err.to_string().contains("implies"), "{err}");

        // A correct row for the same id restores normally.
        let mut good = bad;
        good.ufs_path = curvine_model::join_mount_sub_path(&source.ufs_path, "ds");
        fs.fs_dir
            .write()
            .store_bind_mount(good.clone(), false)
            .unwrap();
        let restored = crate::master::mount::MountManager::new(fs.clone());
        restored.restore().unwrap();
        let view = restored
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/bad-view")
            .unwrap();
        assert_eq!(view.bind_sub_path.as_deref(), Some("ds"));
        assert_eq!(view.ufs_path, good.ufs_path);

        restored.umount("/bad-view").unwrap();
        restored.umount("/data").unwrap();
    }

    #[test]
    fn bind_view_survives_restore_and_guards_source_unmount() {
        let fs = test_fs("bind-restore");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-r-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let rw = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(None, "/data", &format!("file://{}", root.display()), &rw)
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;
        let view_rw = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/view", source_id, "", &view_rw)
            .unwrap();

        // An update must not reach the state creation forbids, from either
        // side: the source cannot switch write type under a view, and the
        // view cannot switch away from its source's.
        let source_fs = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .write_type(curvine_model::WriteType::FsMode)
            .build();
        assert!(mount_manager.mount(None, "/data", "", &source_fs).is_err());
        let view_fs = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .write_type(curvine_model::WriteType::FsMode)
            .build();
        assert!(mount_manager.mount(None, "/view", "", &view_fs).is_err());

        // A view shares its source's UFS connection: property and provider
        // overrides are refused on creation and update.
        let with_prop = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadOnly)
            .add_property("s3.endpoint_url", "http://other.example.com")
            .build();
        assert!(mount_manager
            .bind_mount("/view2", source_id, "", &with_prop)
            .is_err());
        let update_prop = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .add_property("s3.endpoint_url", "http://other.example.com")
            .build();
        assert!(mount_manager
            .mount(None, "/view", "", &update_prop)
            .is_err());

        // A fresh manager shares the same table and restores from RocksDB.
        let restored = crate::master::mount::MountManager::new(fs.clone());
        restored.restore().unwrap();
        let view = restored
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/view")
            .unwrap();
        assert_eq!(view.bind_of, Some(source_id));
        assert!(fs.file_status("/view").is_ok());

        let update = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .access_mode(curvine_model::AccessMode::ReadOnly)
            .build();
        mount_manager.mount(None, "/view", "", &update).unwrap();
        let after_update = crate::master::mount::MountManager::new(fs.clone());
        after_update.restore().unwrap();
        let view = after_update
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/view")
            .unwrap();
        assert_eq!(view.bind_of, Some(source_id));
        assert!(view.access_mode.is_read_only());

        // A source property update (credential rotation) reaches every view,
        // which shares the source's UFS connection.
        let rotate = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .add_property("s3.session_token", "rotated")
            .build();
        mount_manager.mount(None, "/data", "", &rotate).unwrap();
        let view = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/view")
            .unwrap();
        assert_eq!(
            view.properties.get("s3.session_token").map(String::as_str),
            Some("rotated")
        );

        assert!(mount_manager.umount("/data").is_err());
        mount_manager.umount("/view").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    #[test]
    fn plain_mount_write_type_cannot_change_on_update() {
        let fs = test_fs("plain-write-type");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-plain-wt-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();
        let cache = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .build();
        mount_manager
            .mount(
                None,
                "/plain",
                &format!("file://{}", root.display()),
                &cache,
            )
            .unwrap();

        // No views involved: a flip would still strand unexported cache copies
        // (or double-write), so the master refuses it for every mount.
        let flip = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .write_type(curvine_model::WriteType::FsMode)
            .build();
        assert!(mount_manager.mount(None, "/plain", "", &flip).is_err());
        let mount = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/plain")
            .unwrap();
        assert!(mount.is_cache_mode());
        mount_manager.umount("/plain").unwrap();
    }

    #[test]
    fn bind_mount_shares_inode_and_enforces_view_policy() {
        let fs = test_fs("bind-mount");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let rw = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(None, "/data", &format!("file://{}", root.display()), &rw)
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;

        let view_rw = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .bind_mount("/view", source_id, "", &view_rw)
            .unwrap();
        let view_ro = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadOnly)
            .build();
        mount_manager
            .bind_mount("/ro", source_id, "", &view_ro)
            .unwrap();

        let created = fs.create("/view/f", true).unwrap();
        let via_data = fs.file_status("/data/f").unwrap();
        assert_eq!(created.id, via_data.id);
        assert_eq!(fs.file_status("/view/f").unwrap().path, "/view/f");

        fs.rename("/view/f", "/data/g", RenameFlags::empty())
            .unwrap();
        assert!(fs.file_status("/data/g").is_ok());
        assert!(fs.file_status("/view/g").is_ok());

        let err = fs.create("/ro/f2", true).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::ReadOnly));

        let err = fs
            .delete_with_mode_if_active("/ro/g", false, DeleteMode::Mounted)
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::ReadOnly));
        let err = fs.free("/ro/g", false).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::ReadOnly));

        assert!(!fs
            .rename("/data/g", "/view/g", RenameFlags::empty())
            .unwrap());
        assert!(fs.file_status("/data/g").is_ok());
        fs.mkdir("/data/a", true).unwrap();
        let err = fs
            .rename("/data/a", "/view/a/b", RenameFlags::empty())
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::InvalidArgument));

        fs.create("/data/glob.log", true).unwrap();
        let listed = fs.glob_status("/view/*.log").unwrap();
        assert!(listed.iter().any(|status| status.path == "/view/glob.log"));
        let entries = fs.glob_entries("/view/*.log").unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "/view/glob.log");

        let fs_mode = MountOptions::builder()
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .write_type(curvine_model::WriteType::FsMode)
            .build();
        let err = mount_manager
            .bind_mount("/view-fs", source_id, "", &fs_mode)
            .unwrap_err();
        assert!(err.to_string().contains("write type must match"));

        let err = fs
            .rename("/view/g", "/other/g", RenameFlags::empty())
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::CrossDevice));
    }

    #[test]
    fn bind_read_only_view_still_requires_the_source_write_type() {
        let fs = test_fs("bind-ro-write-type");
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        let root = std::env::temp_dir().join(format!("curvine-bind-ro-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();

        let source_opts = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadWrite)
            .build();
        mount_manager
            .mount(
                None,
                "/data",
                &format!("file://{}", root.display()),
                &source_opts,
            )
            .unwrap();
        let source_id = mount_manager
            .get_mount_table()
            .unwrap()
            .into_iter()
            .find(|m| m.cv_path == "/data")
            .unwrap()
            .mount_id;

        // Read-only with the source's write type is the supported view.
        let ro_same = MountOptions::builder()
            .write_type(curvine_model::WriteType::CacheMode)
            .access_mode(curvine_model::AccessMode::ReadOnly)
            .build();
        mount_manager
            .bind_mount("/view-ro", source_id, "", &ro_same)
            .unwrap();

        // Read-only does not relax the shared-inode write policy: a view that
        // declares a different write type is still refused.
        let ro_fs = MountOptions::builder()
            .write_type(curvine_model::WriteType::FsMode)
            .access_mode(curvine_model::AccessMode::ReadOnly)
            .build();
        let err = mount_manager
            .bind_mount("/view-ro-fs", source_id, "", &ro_fs)
            .unwrap_err();
        assert!(err.to_string().contains("write type must match"), "{err}");
        assert!(mount_manager
            .get_mount_table()
            .unwrap()
            .iter()
            .all(|m| m.cv_path != "/view-ro-fs"));

        mount_manager.umount("/view-ro").unwrap();
        mount_manager.umount("/data").unwrap();
    }

    #[tokio::test]
    async fn fs_free_validates_path_and_directory_mode() {
        let fs = test_fs("fs-free-validate");
        fs.create("/data/file", true).unwrap();
        fs.mkdir("/data/dir", true).unwrap();
        let free = |path: &str, recursive: bool| {
            let fs = fs.clone();
            let path = path.to_string();
            async move {
                crate::master::mount_http::fs_free(
                    &fs,
                    crate::master::mount_http::FreeBody { path, recursive },
                )
                .await
                .status()
            }
        };

        assert_eq!(free("/data/file", false).await, axum::http::StatusCode::OK);
        assert_eq!(
            free("/data/dir", false).await,
            axum::http::StatusCode::BAD_REQUEST
        );
        assert_eq!(free("/data/dir", true).await, axum::http::StatusCode::OK);
        assert_eq!(
            free("/data/missing", false).await,
            axum::http::StatusCode::NOT_FOUND
        );
        assert_eq!(
            free("data/file", false).await,
            axum::http::StatusCode::BAD_REQUEST
        );
        assert_eq!(free("", false).await, axum::http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn fs_list_shared_ancestor_has_no_mount_id() {
        let fs = test_fs("fs-list-ancestor");
        let root_a = std::env::temp_dir().join(format!("curvine-fs-list-a-{}", Utils::rand_str(8)));
        let root_b = std::env::temp_dir().join(format!("curvine-fs-list-b-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root_a).unwrap();
        std::fs::create_dir_all(&root_b).unwrap();
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        mount_manager
            .unprotected_add_mount(local_mount(&root_a, "/data/a", 1))
            .unwrap();
        mount_manager
            .unprotected_add_mount(local_mount(&root_b, "/data/b", 2))
            .unwrap();

        let (status, body) = list_response(&fs, &mount_manager, "/").await;
        assert_eq!(status, axum::http::StatusCode::OK);
        let data = body["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["path"] == "/data")
            .unwrap();
        assert_eq!(data["source"], "mount");
        assert!(data["mount_id"].is_null());
    }

    #[tokio::test]
    async fn fs_list_caps_a_large_mount_page() {
        let fs = test_fs("fs-list-cap");
        let root = std::env::temp_dir().join(format!("curvine-fs-list-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();
        for id in 0..5001 {
            std::fs::write(root.join(format!("file-{id}")), b"").unwrap();
        }
        let mount_manager = crate::master::mount::MountManager::new(fs.clone());
        mount_manager
            .unprotected_add_mount(local_mount(&root, "/mnt", 8))
            .unwrap();

        let (status, body) = list_response(&fs, &mount_manager, "/mnt").await;
        assert_eq!(status, axum::http::StatusCode::OK);
        assert_eq!(body["entries"].as_array().unwrap().len(), 5000);
        assert_eq!(body["total"], 5001);
        assert_eq!(body["truncated"], true);
    }
}

#[cfg(test)]
mod read_cache_tracker_tests {
    use super::*;
    use crate::master::master_handler::read_cache_tests::{
        close, create, credit, fixture, heartbeat,
    };
    use std::cell::RefCell;

    type PublicationHook = Box<dyn FnOnce(&MasterFilesystem)>;
    thread_local! {
        // One-shot hooks affect only this test's synchronous publication call.
        static PUBLICATION_HOOKS: RefCell<[Option<PublicationHook>; 4]> =
            RefCell::new([None, None, None, None]);
    }

    pub(super) fn publication_hook(fs: &MasterFilesystem, stage: usize) {
        let hook = PUBLICATION_HOOKS.with(|hooks| hooks.borrow_mut()[stage].take());
        if let Some(hook) = hook {
            hook(fs);
        }
    }

    struct Hooks;
    impl Drop for Hooks {
        fn drop(&mut self) {
            PUBLICATION_HOOKS.with(|hooks| *hooks.borrow_mut() = [None, None, None, None]);
        }
    }

    fn hook(stage: usize, f: impl FnOnce(&MasterFilesystem) + 'static) -> Hooks {
        PUBLICATION_HOOKS.with(|hooks| hooks.borrow_mut()[stage] = Some(Box::new(f)));
        Hooks
    }

    const M: i64 = 1 << 20;

    fn publish(fs: &MasterFilesystem, b: &LocatedBlock, via_setattr: bool) {
        if via_setattr {
            fs.set_attr("/b", SetAttrOptsBuilder::new().ufs_mtime(123).build())
                .unwrap();
        } else {
            close(fs, "/b", b, false, true);
        }
    }

    fn prepared(via_setattr: bool) -> (MasterFilesystem, LocatedBlock, LocatedBlock) {
        let fs = fixture(true);
        let c = create(&fs, "/c", false);
        let b = create(&fs, "/b", true);
        if via_setattr {
            close(&fs, "/b", &b, false, false);
        }
        (fs, b, c)
    }

    #[test]
    fn read_cache_publication_releases_namespace_before_lookup_and_enrollment() {
        for via_setattr in [false, true] {
            let (fs, b, c) = prepared(via_setattr);
            let visited = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut guards = Vec::new();
            for stage in [0, 1] {
                let visited = visited.clone();
                guards.push(hook(stage, move |fs| {
                    // try_write fails immediately instead of hanging on a lock regression.
                    assert!(fs.fs_dir.try_write().is_ok(), "stage={stage}");
                    assert!(fs.worker_manager.try_write().is_ok());
                    let tracker = fs.new_cache_files.try_lock().unwrap();
                    for entry in tracker.files.values() {
                        assert_eq!(Arc::strong_count(&entry.lease), 1);
                    }
                    drop(tracker);
                    assert_eq!(credit(fs), 20 * M, "settlement precedes publication");
                    visited.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }));
            }
            publish(&fs, &b, via_setattr);
            assert_eq!(visited.load(std::sync::atomic::Ordering::Relaxed), 2);
            let token = heartbeat(&fs, 2, None, HeartbeatStatus::Running).cache_reservation_fence;
            assert!(token.is_some());
            heartbeat(&fs, 3, token.clone(), HeartbeatStatus::Running);
            heartbeat(&fs, 4, token, HeartbeatStatus::Running);
            let wm = fs.worker_manager.read();
            assert_eq!(wm.get_worker(100).unwrap().scheduled_bytes, 16 * M);
            assert_eq!(
                wm.get_worker(100).unwrap().scheduled_blocks[&c.block.id].1,
                16 * M
            );
        }
    }

    #[test]
    fn read_cache_deferred_publication_revalidates_mutations_and_epoch() {
        for via_setattr in [false, true] {
            for stage in [0, 1] {
                for mutation in 0..11 {
                    let (fs, b, c) = prepared(via_setattr);
                    let block = b.clone();
                    let _hook = hook(stage, move |fs| {
                        match mutation {
                            0 => {
                                fs.open_file(
                                    "/b",
                                    CreateFileOptsBuilder::new().build(),
                                    OpenFlags::new_write_only(),
                                )
                                .unwrap();
                            }
                            1 => {
                                fs.create_with_opts(
                                    "/b",
                                    CreateFileOptsBuilder::new().build(),
                                    OpenFlags::new_create().set_overwrite(true),
                                )
                                .unwrap();
                            }
                            2 => {
                                fs.resize("/b", FileAllocOpts::with_truncate(4 * M))
                                    .unwrap();
                            }
                            3 => {
                                fs.assign_worker(
                                    "/b",
                                    block.block.clone(),
                                    Default::default(),
                                    vec![],
                                )
                                .unwrap();
                            }
                            4 => close(fs, "/b", &block, false, true),
                            5 => close(fs, "/b", &block, true, false),
                            6 => {
                                let mut changed = CommitBlock::from(&block);
                                changed.block_len = 8 * M;
                                fs.complete_file("/b", None, 8 * M, vec![changed], "", false, None)
                                    .unwrap();
                            }
                            7 => fs
                                .master_monitor
                                .set_term_for_test(fs.master_monitor.term() + 1),
                            8 => fs.master_monitor.set_role_for_test(RoleState::Follower),
                            9 => {
                                let mut tracker = fs.cache_creation_tracker();
                                let id = *tracker
                                    .files
                                    .iter()
                                    .find(|(_, entry)| entry.closed)
                                    .unwrap()
                                    .0;
                                let now =
                                    tracker.files[&id].created_at + CACHE_FILE_ELIGIBILITY_TTL_MS;
                                tracker.insert_at(-1, now);
                            }
                            _ => {
                                // Even a replacement lease for the same inode must not
                                // authorize work captured for its previous generation.
                                let mut tracker = fs.cache_creation_tracker();
                                let entry = tracker
                                    .files
                                    .values_mut()
                                    .find(|entry| entry.closed)
                                    .unwrap();
                                entry.lease = Arc::new(());
                            }
                        }
                    });
                    publish(&fs, &b, via_setattr);
                    let before = credit(&fs);
                    fs.master_monitor.set_role_for_test(RoleState::Leader);
                    let token =
                        heartbeat(&fs, 2, None, HeartbeatStatus::Running).cache_reservation_fence;
                    assert!(
                        token.is_none(),
                        "setattr={via_setattr}, stage={stage}, mutation={mutation}"
                    );
                    heartbeat(&fs, 3, None, HeartbeatStatus::Running);
                    assert_eq!(credit(&fs), before);
                    assert_eq!(
                        fs.worker_manager
                            .read()
                            .get_worker(100)
                            .unwrap()
                            .scheduled_blocks[&c.block.id]
                            .1,
                        16 * M
                    );
                }
            }
        }
    }

    #[test]
    fn read_cache_publication_drops_temporary_lease_before_heartbeat_can_confirm() {
        for via_setattr in [false, true] {
            let (fs, b, _) = prepared(via_setattr);
            let _revoke = hook(2, |fs| {
                assert!(fs.worker_manager.try_write().is_err());
                assert!(fs.fs_dir.try_write().is_ok());
                // Simulate the namespace-side revocation while enrollment holds
                // wm: the publisher must drop the last strong lease before ACKs.
                let mut tracker = fs.cache_creation_tracker();
                let id = *tracker.files.iter().find(|(_, e)| e.closed).unwrap().0;
                let lease = Arc::downgrade(&tracker.files[&id].lease);
                tracker.files.remove(&id);
                assert!(
                    lease.upgrade().is_some(),
                    "publisher temporarily owns the lease"
                );
            });
            let visited = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let seen = visited.clone();
            let _after_unlock = hook(3, move |fs| {
                assert!(fs.worker_manager.try_write().is_ok());
                let token =
                    heartbeat(fs, 2, None, HeartbeatStatus::Running).cache_reservation_fence;
                assert!(token.is_none(), "revoked lease must not survive wm unlock");
                heartbeat(fs, 3, token, HeartbeatStatus::Running);
                assert_eq!(credit(fs), 20 * M);
                seen.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            publish(&fs, &b, via_setattr);
            assert!(visited.load(std::sync::atomic::Ordering::Relaxed));
        }
    }

    #[test]
    fn read_cache_deferred_publication_respects_reclamation_and_worker_replacement() {
        for via_setattr in [false, true] {
            for event in 0..4 {
                let (fs, b, c) = prepared(via_setattr);
                let block_id = b.block.id;
                let _hook = hook(1, move |fs| {
                    if event == 1 {
                        fs.delete("/b", false).unwrap();
                    }
                    let mut wm = fs.worker_manager.write();
                    match event {
                        0 => {
                            let w = wm.worker_map.workers.get_mut(&100).unwrap();
                            let previous = w.available;
                            w.available -= 4 * M;
                            w.reclaim_scheduled_from_heartbeat(previous);
                        }
                        1 => wm.deleted_block(100, block_id),
                        2 => {
                            // Session replacement drops proof even if aggregate
                            // reservations carry forward conservatively.
                            let old = wm.worker_map.workers.get_mut(&100).unwrap();
                            let mut replacement = old.clone();
                            replacement.worker_session_id = "replacement".into();
                            replacement.read_cache_reservation = None;
                            replacement.carry_scheduled_from(old);
                            *old = replacement;
                        }
                        _ => {
                            wm.worker_map.workers.swap_remove(&100);
                        }
                    }
                });
                publish(&fs, &b, via_setattr);
                if event == 3 {
                    assert!(fs.worker_manager.read().get_worker(100).is_none());
                    continue;
                }
                // An ignored/expired proof must not pay back C's credit.
                let mut wm = fs.worker_manager.write();
                let w = wm.worker_map.workers.get_mut(&100).unwrap();
                let before = w.scheduled_bytes;
                let c_before = w.scheduled_blocks[&c.block.id].1;
                assert!(w
                    .confirm_read_cache_credit(Some(2), None, 1, 3000, || "token".into())
                    .is_none());
                assert_eq!(w.scheduled_bytes, before);
                assert_eq!(w.scheduled_blocks[&c.block.id].1, c_before);
                if event == 1 {
                    assert!(!w.scheduled_blocks.contains_key(&block_id));
                }
            }
        }
    }

    #[test]
    fn read_cache_deferred_publication_uses_inode_identity_and_coalesces_publishers() {
        for via_setattr in [false, true] {
            for duplicate in [false, true] {
                let (fs, b, _) = prepared(via_setattr);
                let _hook = hook(0, move |fs| {
                    if duplicate {
                        // The second SetAttr publishes while the first caller
                        // is between its namespace mutation and locations read.
                        fs.set_attr("/b", SetAttrOptsBuilder::new().ufs_mtime(124).build())
                            .unwrap();
                    } else {
                        fs.rename("/b", "/renamed", RenameFlags::empty()).unwrap();
                    }
                });
                publish(&fs, &b, via_setattr);
                let token =
                    heartbeat(&fs, 2, None, HeartbeatStatus::Running).cache_reservation_fence;
                assert!(token.is_some());
                heartbeat(&fs, 3, token.clone(), HeartbeatStatus::Running);
                heartbeat(&fs, 4, token, HeartbeatStatus::Running);
                assert_eq!(credit(&fs), 16 * M);
                assert!(heartbeat(&fs, 5, None, HeartbeatStatus::Running)
                    .cache_reservation_fence
                    .is_none());
            }
        }
    }

    #[test]
    fn read_cache_publication_lookup_failure_preserves_success_and_allows_retry() {
        use crate::master::meta::store::RocksInodeStore;
        use curvine_rocksdb::RocksUtils;
        use std::rc::Rc;

        for via_setattr in [false, true] {
            let (fs, b, _) = prepared(via_setattr);
            let restore = Rc::new(RefCell::new(None));
            let saved = restore.clone();
            let _hook = hook(0, move |fs| {
                let id = *fs
                    .cache_creation_tracker()
                    .files
                    .iter()
                    .find(|(_, entry)| entry.closed)
                    .unwrap()
                    .0;
                let key = RocksUtils::i64_to_bytes(id);
                let fs_dir = fs.fs_dir.read();
                let db = &fs_dir.store.store.db;
                let value = db.get_cf(RocksInodeStore::CF_INODES, key).unwrap().unwrap();
                db.put_cf(RocksInodeStore::CF_INODES, key, [0xff]).unwrap();
                *saved.borrow_mut() = Some((key, value));
            });
            // The metadata mutation already succeeded; optional proof lookup
            // failure must not turn its response into an ambiguous write error.
            publish(&fs, &b, via_setattr);
            assert_eq!(credit(&fs), 20 * M);
            assert!(fs
                .cache_creation_tracker()
                .files
                .values()
                .all(|entry| !entry.published));
            let (key, value) = restore.borrow_mut().take().unwrap();
            fs.fs_dir
                .read()
                .store
                .store
                .db
                .put_cf(RocksInodeStore::CF_INODES, key, value)
                .unwrap();
            fs.set_attr("/b", SetAttrOptsBuilder::new().ufs_mtime(124).build())
                .unwrap();
            let token = heartbeat(&fs, 2, None, HeartbeatStatus::Running).cache_reservation_fence;
            assert!(token.is_some());
            heartbeat(&fs, 3, token, HeartbeatStatus::Running);
            assert_eq!(credit(&fs), 16 * M);
        }
    }

    #[test]
    fn read_cache_tracker_is_bounded_and_pruning_revokes_leases() {
        let mut tracker = NewCacheFiles::default();
        for id in 0..CACHE_FILE_TRACKER_LIMIT as i64 {
            tracker.insert_at(id, 0);
        }
        let lease = Arc::downgrade(&tracker.files[&0].lease);
        let events = tracker.insert_at(CACHE_FILE_TRACKER_LIMIT as i64, 0);
        assert_eq!(
            events.skipped[ReadCacheSkipReason::TrackerLimit as usize],
            1
        );
        assert_eq!(tracker.files.len(), CACHE_FILE_TRACKER_LIMIT);
        assert_eq!(tracker.prune_queue.len(), CACHE_FILE_TRACKER_LIMIT);
        assert!(!tracker
            .files
            .contains_key(&(CACHE_FILE_TRACKER_LIMIT as i64)));
        // Advance time, then perform enough bounded prune steps to visit all
        // expired entries. No full tracker scan is needed for one create.
        let mut expired = 0;
        for id in 1..=CACHE_FILE_TRACKER_LIMIT / CACHE_FILE_PRUNE_BUDGET {
            let events = tracker.insert_at(
                (CACHE_FILE_TRACKER_LIMIT + id) as i64,
                CACHE_FILE_ELIGIBILITY_TTL_MS,
            );
            expired += events.skipped[ReadCacheSkipReason::TrackerTtl as usize];
        }
        assert_eq!(expired, CACHE_FILE_TRACKER_LIMIT as i64);
        assert!(lease.upgrade().is_none());
        assert!(tracker.files.len() <= CACHE_FILE_TRACKER_LIMIT);
        assert!(tracker.prune_queue.len() <= CACHE_FILE_TRACKER_LIMIT);
    }

    #[test]
    fn read_cache_tracker_drops_published_entries_after_confirmation() {
        let mut tracker = NewCacheFiles::default();
        tracker.insert_at(1, 0);
        let lease = Arc::downgrade(&tracker.files[&1].lease);
        tracker.files.get_mut(&1).unwrap().published = true;
        tracker.insert_at(2, 0);
        assert!(tracker.files.contains_key(&1));
        drop(lease);
        let events = tracker.insert_at(3, 0);
        assert_eq!(events, ReadCacheReservationEvents::default());
        assert!(!tracker.files.contains_key(&1));
    }
}
