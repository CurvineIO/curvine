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

//! Dir-space manager: path resolution, scan orchestration and query API.
//!
//! The manager owns the immutable [`DirSpaceSnapshotStore`], enforces the
//! single-scan-permit invariant (at most one global or point round in flight,
//! Task 6 reuses the same permit for point rounds) and serves content-summary
//! queries against published generations.
//!
//! Invariants (design doc §9, §12):
//!
//! - Scans only run while [`MasterMonitor::serving_term`] yields the captured
//!   serving term; a scan running when the term changes never publishes.
//! - Failed rounds never publish: the previous good generation stays
//!   queryable. The generation counter only advances on successful publish.
//! - Queries never fabricate zero values: a directory not covered by any
//!   published generation is a `SnapshotMiss`, mapped by Task 8 to the wire
//!   `SnapshotNotReady` error.
//! - Point selection resolves both the query path and the candidate point
//!   root inside one short `fs_dir` read lock; the store then compares by
//!   generation, never by wall clock.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use curvine_config::MasterConf;
use curvine_core_error::{err_box, CommonResult};
use curvine_runtime::common::LocalTime;
use log::{info, warn};

use crate::master::fs::MasterFilesystem;
use crate::master::space::scanner::{GlobalScanner, PointScanner, ScanContext, ScanLimits};
use crate::master::space::store::DirSpaceSnapshotStore;
use crate::master::space::types::{DirSpaceSnapshot, ScanAbortReason, ScanError, SnapshotMeta};
use crate::master::MountManager;
use std::collections::HashSet;

/// Outcome of one attempted global scan round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanOutcome {
    /// A new generation was published.
    Success,
    /// Another scan already holds the permit.
    Busy,
    /// The feature is disabled by configuration.
    Disabled,
    /// This master is not the active master.
    RoleLost,
    /// The scan ran but failed; nothing was published.
    Failed,
    /// The scan hit its cooperative deadline.
    Timeout,
    /// The scan hit a resource limit.
    Limit,
}

impl ScanOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            ScanOutcome::Success => "success",
            ScanOutcome::Busy => "busy",
            ScanOutcome::Disabled => "disabled",
            ScanOutcome::RoleLost => "role_lost",
            ScanOutcome::Failed => "failed",
            ScanOutcome::Timeout => "timeout",
            ScanOutcome::Limit => "limit",
        }
    }
}

/// Errors surfaced by [`DirSpaceManager::query`]. Task 8 maps these onto the
/// public wire errors (`Unsupported`, `SnapshotNotReady`, `FileNotFound`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirSpaceQueryError {
    /// The dir-space feature is disabled.
    Disabled,
    /// No published generation contains the queried directory.
    SnapshotMiss(crate::master::space::store::SnapshotMiss),
    /// The queried path is invalid or does not resolve.
    Path(String),
}

/// Scan driver plus query facade over the published snapshot generations.
pub struct DirSpaceManager {
    fs: MasterFilesystem,
    /// Kept so callers can share the mount table. Mounts are not scanned
    /// unless their path is in the explicit tracked-path list.
    #[allow(dead_code)]
    mount_manager: Arc<MountManager>,
    conf: Arc<MasterConf>,
    store: DirSpaceSnapshotStore,
    pub(crate) scan_permit: AtomicBool,
    enabled: bool,
    file_paths: Vec<String>,
    /// Bumped when the tracked point catalog changes so the coordinator syncs
    /// the published points before its next round.
    config_epoch: AtomicU64,
}

impl DirSpaceManager {
    /// `mount_manager` is consumed by Task 6 to auto-track fs-mode mounts; it
    /// is accepted here so the wiring is stable across the two tasks.
    pub fn new(
        fs: MasterFilesystem,
        mount_manager: Arc<MountManager>,
        conf: Arc<MasterConf>,
    ) -> Self {
        Self {
            fs,
            mount_manager,
            enabled: conf.dir_space.enabled,
            file_paths: conf.dir_space.tracked_paths_normalized.clone(),
            config_epoch: AtomicU64::new(0),
            conf,
            store: DirSpaceSnapshotStore::new(),
            scan_permit: AtomicBool::new(false),
        }
    }

    /// Whether dir-space scanning and snapshot queries are enabled.
    pub fn tracking_enabled(&self) -> bool {
        self.enabled
    }

    /// Generation of the tracked point catalog and admission roots.
    pub fn config_epoch(&self) -> u64 {
        self.config_epoch.load(Ordering::SeqCst)
    }

    pub(crate) fn bump_config_epoch(&self) {
        self.config_epoch.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn scan_enabled(&self) -> bool {
        self.tracking_enabled() || self.fs.fs_dir.read().admission.active
    }

    /// Effective explicit list, including `/` when the global scan is selected.
    fn explicit_paths(&self) -> Vec<String> {
        self.file_paths.clone()
    }

    pub fn tracks_root(&self) -> bool {
        (self.tracking_enabled() && self.file_paths.iter().any(|path| path == "/"))
            || self
                .fs
                .fs_dir
                .read()
                .admission
                .roots
                .contains_key(&crate::master::meta::inode::ROOT_INODE_ID)
    }

    pub fn store(&self) -> &DirSpaceSnapshotStore {
        &self.store
    }

    /// Configured global scan interval in milliseconds (coordinator cadence).
    pub fn interval_ms(&self) -> u64 {
        self.conf.dir_space.global_scan_interval_ms()
    }

    /// Configured tracked-point scan interval in milliseconds.
    pub fn point_interval_ms(&self) -> u64 {
        self.conf.dir_space.tracked_scan_interval_ms()
    }

    /// Refresh the global snapshot age metric from the published generation.
    pub fn refresh_global_age(&self) {
        if let Some(global) = self.store.global() {
            let age_ms = (now_unix_ms() as i64 - global.meta.finished_ms).max(0) as u64;
            if let Ok(metrics) = crate::master::Master::get_metrics() {
                metrics
                    .dir_space_global_age_seconds
                    .set((age_ms / 1000) as i64);
            }
        }
    }

    /// Refresh tracked-point aggregate gauges (no per-path labels).
    pub(super) fn refresh_point_metrics(&self, count: usize) {
        if let Ok(metrics) = crate::master::Master::get_metrics() {
            metrics.dir_space_points_configured.set(count as i64);
            let points = self.store.points();
            metrics.dir_space_points_ready.set(points.len() as i64);
            let total_entries: usize = points.values().map(|p| p.entries.len()).sum();
            metrics.dir_space_points_entries.set(total_entries as i64);
            let oldest_age_secs = points
                .values()
                .map(|p| (now_unix_ms() as i64 - p.meta.finished_ms).max(0) as u64 / 1000)
                .max();
            metrics
                .dir_space_points_oldest_age_seconds
                .set(oldest_age_secs.unwrap_or(0) as i64);
        }
    }

    fn global_limits(&self) -> ScanLimits {
        let conf = &self.conf.dir_space;
        ScanLimits {
            max_inodes: conf.max_inodes,
            max_edges: conf.max_edges,
            max_dirs: conf.max_dirs,
            max_depth: conf.max_depth,
            memory_budget_bytes: conf.memory_budget_bytes(),
            max_inode_record_bytes: conf.max_inode_record_bytes(),
        }
    }

    fn point_limits(&self) -> ScanLimits {
        let conf = &self.conf.dir_space;
        ScanLimits {
            max_inodes: conf.track_max_inodes,
            max_edges: conf.track_max_edges,
            max_dirs: conf.max_dirs,
            max_depth: conf.track_max_depth,
            memory_budget_bytes: conf.track_memory_budget_bytes(),
            max_inode_record_bytes: conf.max_inode_record_bytes(),
        }
    }

    /// Point-scan paths from the explicit list and uncovered quota roots.
    /// `/` is omitted; it selects the global scan via [`Self::tracks_root`].
    pub fn effective_tracked_paths(&self) -> Vec<String> {
        let mut paths = if self.tracking_enabled() {
            self.explicit_paths()
        } else {
            Vec::new()
        };
        paths.retain(|path| path != "/");
        paths.sort();
        paths.dedup();
        let mut quota_roots = HashSet::new();
        if !self.tracks_root() {
            let mut roots: Vec<String> = self
                .fs
                .fs_dir
                .read()
                .admission
                .roots
                .values()
                .filter(|path| !crate::master::meta::trash::is_reserved_path(path))
                .cloned()
                .collect();
            // Sort roots before deduplicating so the result is independent of
            // HashMap iteration order; explicit points are always preserved.
            roots.sort();
            quota_roots.extend(roots.iter().cloned());
            let mut covered: HashSet<String> = paths.iter().cloned().collect();
            for path in roots {
                let covered_by_ancestor = path
                    .match_indices('/')
                    .skip(1)
                    .any(|(i, _)| covered.contains(&path[..i]));
                if covered.insert(path.clone()) && !covered_by_ancestor {
                    paths.push(path);
                }
            }
        }
        // Quota roots go first in each round so their snapshots stay within
        // quota_lifetime; ties remain deterministic.
        paths.sort_by(|a, b| {
            (!quota_roots.contains(a))
                .cmp(&(!quota_roots.contains(b)))
                .then_with(|| a.cmp(b))
        });
        paths
    }

    /// Drop published snapshots that the current explicit list no longer covers.
    pub fn sync_tracked_point_catalog(&self) -> usize {
        if !self.tracks_root() && self.store.clear_global() {
            if let Ok(metrics) = crate::master::Master::get_metrics() {
                metrics.dir_space_global_ready.set(0);
            }
        }
        let effective: HashSet<String> = self.effective_tracked_paths().into_iter().collect();
        self.store.retain_points(&effective);
        effective.len()
    }

    /// Resolve one tracked path to its directory inode id under a short read
    /// lock. Returns `None` when the path is missing or not a directory.
    fn resolve_tracked_root(&self, path: &str) -> Option<i64> {
        resolve_dir_id(&self.fs.fs_dir.read(), path).ok()
    }

    /// Attempt one tracked-point refresh round starting at `start_index` in the
    /// effective path list. Returns the next round-robin cursor and whether the
    /// full list was completed within the round deadline.
    pub fn try_scan_tracked_points(&self, start_index: usize) -> (ScanOutcome, usize, bool) {
        if !self.scan_enabled() {
            return (ScanOutcome::Disabled, start_index, false);
        }
        let Some(term) = self.fs.master_monitor.serving_term() else {
            self.record_simple_outcome_for_scope("point", ScanOutcome::RoleLost);
            return (ScanOutcome::RoleLost, start_index, false);
        };
        if self
            .scan_permit
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            self.record_simple_outcome_for_scope("point", ScanOutcome::Busy);
            return (ScanOutcome::Busy, start_index, false);
        }
        let _permit = PermitGuard(&self.scan_permit);
        let epoch = self.config_epoch();
        let paths = self.effective_tracked_paths();
        if paths.is_empty() {
            return (ScanOutcome::Success, 0, true);
        }

        let timeout_ms = self.conf.dir_space.tracked_scan_timeout_ms();
        let monitor = self.fs.master_monitor.clone();
        let deadline = Instant::now() + std::time::Duration::from_millis(timeout_ms);
        let monitor_for_ctx = monitor.clone();
        let context = ScanContext {
            deadline,
            is_active: Box::new(move || monitor_for_ctx.serving_term() == Some(term)),
            limits: self.point_limits(),
        };
        let mut index = start_index % paths.len();
        let mut scanned = 0usize;
        let mut any_success = false;

        loop {
            if Instant::now() >= deadline {
                break;
            }
            if monitor.serving_term() != Some(term) {
                self.record_simple_outcome_for_scope("point", ScanOutcome::RoleLost);
                return (ScanOutcome::RoleLost, index, false);
            }

            let path = &paths[index];
            let Some(root_id) = self.resolve_tracked_root(path) else {
                warn!(
                    "dir-space tracked point {} skipped: path missing or not a directory",
                    path
                );
                index = (index + 1) % paths.len();
                scanned += 1;
                if scanned >= paths.len() {
                    return (ScanOutcome::Success, 0, true);
                }
                continue;
            };

            let started_ms = LocalTime::mills() as i64;
            let result = self.run_scan(&context, Some(root_id), term);
            let duration_ms = (LocalTime::mills() as i64 - started_ms).max(0) as u64;
            match result {
                Ok(snapshot) => {
                    if monitor.serving_term() != Some(term) {
                        Self::record_failure("point", ScanOutcome::RoleLost, duration_ms);
                        return (ScanOutcome::RoleLost, index, false);
                    }
                    if epoch != self.config_epoch() {
                        return (ScanOutcome::Success, 0, false);
                    }
                    let snapshot = self.store.publish_point(path, snapshot);
                    info!(
                        "dir-space point scan published {} generation {} in {} ms",
                        path, snapshot.meta.generation, duration_ms
                    );
                    Self::record_success("point", duration_ms, &snapshot);
                    any_success = true;
                }
                Err(e) => {
                    let outcome = classify_scan_error(&e);
                    warn!(
                        "dir-space point scan {} {:?} after {} ms: {}",
                        path, outcome, duration_ms, e
                    );
                    Self::record_failure("point", outcome, duration_ms);
                }
            }

            index = (index + 1) % paths.len();
            scanned += 1;
            if scanned >= paths.len() {
                let outcome = if any_success {
                    ScanOutcome::Success
                } else {
                    ScanOutcome::Failed
                };
                return (outcome, 0, true);
            }
        }

        let outcome = if any_success {
            ScanOutcome::Success
        } else {
            ScanOutcome::Timeout
        };
        (outcome, index, false)
    }

    fn record_simple_outcome_for_scope(&self, scope: &str, outcome: ScanOutcome) {
        if let Ok(metrics) = crate::master::Master::get_metrics() {
            metrics
                .dir_space_scan_total
                .with_label_values(&[scope, outcome.as_str()])
                .inc();
        }
    }

    fn record_success(scope: &str, duration_ms: u64, snapshot: &DirSpaceSnapshot) {
        if let Ok(metrics) = crate::master::Master::get_metrics() {
            let meta = &snapshot.meta;
            metrics
                .dir_space_scan_total
                .with_label_values(&[scope, "success"])
                .inc();
            metrics
                .dir_space_scan_duration_ms
                .with_label_values(&[scope, "success"])
                .observe(duration_ms as f64);
            metrics
                .dir_space_scan_inodes
                .with_label_values(&[scope])
                .set(meta.inode_count as i64);
            metrics
                .dir_space_scan_edges
                .with_label_values(&[scope])
                .set(meta.edge_count as i64);
            metrics
                .dir_space_scan_anomalies
                .with_label_values(&[scope])
                .set(meta.anomaly_count as i64);
            if snapshot.source == super::SnapshotSource::Global {
                metrics.dir_space_global_ready.set(1);
                metrics
                    .dir_space_global_generation
                    .set(meta.generation as i64);
                metrics
                    .dir_space_global_entries
                    .set(snapshot.entries.len() as i64);
            }
        }
    }

    fn record_failure(scope: &str, outcome: ScanOutcome, duration_ms: u64) {
        if let Ok(metrics) = crate::master::Master::get_metrics() {
            let labels = [scope, outcome.as_str()];
            metrics
                .dir_space_scan_total
                .with_label_values(&labels)
                .inc();
            metrics
                .dir_space_scan_duration_ms
                .with_label_values(&labels)
                .observe(duration_ms as f64);
        }
    }

    /// Attempt one global scan round.
    ///
    /// A single `AtomicBool` permit serializes rounds; the guard releases it
    /// on every return path. Failures never publish, so the previous good
    /// generation survives.
    pub fn try_scan_global(&self) -> ScanOutcome {
        if !self.scan_enabled() {
            return ScanOutcome::Disabled;
        }
        let Some(term) = self.fs.master_monitor.serving_term() else {
            self.record_simple_outcome_for_scope("global", ScanOutcome::RoleLost);
            return ScanOutcome::RoleLost;
        };
        if !self.tracks_root() {
            return ScanOutcome::Success;
        }
        if self
            .scan_permit
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            self.record_simple_outcome_for_scope("global", ScanOutcome::Busy);
            return ScanOutcome::Busy;
        }
        let _permit = PermitGuard(&self.scan_permit);

        let timeout_ms = self.conf.dir_space.global_scan_timeout_ms();
        let monitor = self.fs.master_monitor.clone();
        let context = ScanContext {
            deadline: Instant::now() + std::time::Duration::from_millis(timeout_ms),
            is_active: Box::new(move || monitor.serving_term() == Some(term)),
            limits: self.global_limits(),
        };

        let started_ms = LocalTime::mills() as i64;
        let result = self.run_scan(&context, None, term);
        let duration_ms = (LocalTime::mills() as i64 - started_ms).max(0) as u64;
        self.record_outcome(result, duration_ms, term)
    }

    fn run_scan(
        &self,
        context: &ScanContext,
        point: Option<i64>,
        term: u64,
    ) -> CommonResult<DirSpaceSnapshot> {
        // One short store clone; the lease (and its store Arc) is dropped
        // before returning so a pending restore can proceed.
        let config_epoch = self.config_epoch();
        let started = Instant::now();
        let lease = {
            let fs_dir = self.fs.fs_dir.read();
            fs_dir.begin_snapshot_scan()?
        };
        let unpublished = match point {
            Some(id) => PointScanner::scan(&lease, id, context)?,
            None => GlobalScanner::scan(&lease, context)?,
        };
        drop(lease);

        let mut entries = unpublished.entries;
        let root_id = unpublished.root_id;
        let root = unpublished.root;
        let quotas = unpublished.quotas;
        // The scanner returns the root aggregate separately. Store it as-is:
        // it already counts this directory, so merging into `empty_dir()`
        // would add one extra directory.
        entries.insert(root_id, root);
        let stats = unpublished.stats;

        Ok(DirSpaceSnapshot {
            meta: SnapshotMeta {
                generation: 0, // assigned by the store on publish
                started_ms: unpublished.started_ms,
                finished_ms: unpublished.finished_ms,
                inode_count: unpublished.inode_count,
                edge_count: unpublished.edge_count,
                anomaly_count: stats.anomaly_count,
                degraded: stats.degraded,
            },
            root_id,
            source: unpublished.source,
            term,
            config_epoch,
            started,
            entries,
            quotas,
        })
    }

    fn record_outcome(
        &self,
        result: CommonResult<DirSpaceSnapshot>,
        duration_ms: u64,
        term: u64,
    ) -> ScanOutcome {
        match result {
            Ok(snapshot) => {
                if self.fs.master_monitor.serving_term() != Some(term) || snapshot.term != term {
                    Self::record_failure("global", ScanOutcome::RoleLost, duration_ms);
                    return ScanOutcome::RoleLost;
                }
                if snapshot.config_epoch == self.config_epoch() && self.tracks_root() {
                    let snapshot = self.store.publish_global(snapshot);
                    info!(
                        "dir-space global scan published generation {} in {} ms",
                        snapshot.meta.generation, duration_ms
                    );
                    Self::record_success("global", duration_ms, &snapshot);
                }
                ScanOutcome::Success
            }
            Err(e) => {
                let outcome = classify_scan_error(&e);
                warn!(
                    "dir-space global scan {:?} after {} ms: {}",
                    outcome, duration_ms, e
                );
                Self::record_failure("global", outcome, duration_ms);
                outcome
            }
        }
    }

    /// Resolve the longest tracked point that component-level-contains
    /// `path`, and validate it against the current namespace.
    ///
    /// Returns `Some((path, dir_id))` when the point root still resolves to
    /// the same inode id it was published with; a stale point (renamed or
    /// deleted root) is skipped. Locking contract: caller must NOT hold the
    /// `fs_dir` lock (this variant takes it itself).
    /// Serve a content-summary query for `path` from published generations.
    ///
    /// Files are not served here (Task 8 resolves them live); the caller is
    /// expected to have verified the path points at a directory.
    pub fn query(
        &self,
        path: &str,
    ) -> Result<crate::master::space::store::DirSpaceQueryResult, DirSpaceQueryError> {
        if !self.scan_enabled() {
            return Err(DirSpaceQueryError::Disabled);
        }
        let Some(term) = self.fs.master_monitor.serving_term() else {
            return Err(snapshot_miss());
        };
        let config_epoch = self.config_epoch();
        let usable = |s: &DirSpaceSnapshot| {
            s.term == term
                && s.config_epoch == config_epoch
                && s.started.elapsed() < s.quota_lifetime(self)
        };

        let normalized = normalize_dir_path(path)?;

        // One short fs_dir read lock covers both the query resolution and the
        // candidate point root validation.
        let fs_dir = self.fs.fs_dir.read();
        let dir_id = resolve_dir_id(&fs_dir, &normalized)
            .map_err(|_| DirSpaceQueryError::Path(path.to_string()))?;
        if !self.tracking_enabled() && !fs_dir.admission.roots.contains_key(&dir_id) {
            return Err(DirSpaceQueryError::Disabled);
        }
        let point = Self::select_point_locked(&fs_dir, &normalized, |p| {
            self.store.point(p).filter(|s| usable(s.as_ref()))
        });
        let result = self
            .store
            .query(dir_id, point.map(|(path, _)| path))
            .map_err(DirSpaceQueryError::SnapshotMiss)?;
        if !usable(&result.snapshot) || self.fs.master_monitor.serving_term() != Some(term) {
            return Err(snapshot_miss());
        }
        Ok(result)
    }

    // Only ancestors can cover this path. Reject renamed or replaced point roots.
    fn select_point_locked<'a>(
        fs_dir: &crate::master::meta::FsDir,
        path: &'a str,
        lookup: impl Fn(&str) -> Option<Arc<DirSpaceSnapshot>>,
    ) -> Option<(&'a str, i64)> {
        std::path::Path::new(path).ancestors().find_map(|ancestor| {
            let candidate = ancestor.to_str()?;
            let snapshot = lookup(candidate)?;
            let id = resolve_dir_id(fs_dir, candidate).ok()?;
            (id == snapshot.root_id).then_some((candidate, id))
        })
    }
}

fn now_unix_ms() -> u64 {
    LocalTime::mills()
}

fn classify_scan_error(err: &curvine_core_error::CommonError) -> ScanOutcome {
    let Some(err) = err.downcast_ref::<ScanError>() else {
        return ScanOutcome::Failed;
    };
    match err.reason {
        ScanAbortReason::Cancelled | ScanAbortReason::RoleLost => ScanOutcome::RoleLost,
        ScanAbortReason::Timeout => ScanOutcome::Timeout,
        ScanAbortReason::Limit => ScanOutcome::Limit,
        ScanAbortReason::Failed => ScanOutcome::Failed,
    }
}

/// Releases the scan permit on every return path.
struct PermitGuard<'a>(&'a AtomicBool);

impl Drop for PermitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

fn snapshot_miss() -> DirSpaceQueryError {
    DirSpaceQueryError::SnapshotMiss(crate::master::space::store::SnapshotMiss::NoSnapshot)
}

/// Normalize a queried directory path to a component-level absolute form.
fn normalize_dir_path(path: &str) -> Result<String, DirSpaceQueryError> {
    let path = path.trim();
    if !crate::master::meta::inode::InodeView::is_full_path(path) {
        return Err(DirSpaceQueryError::Path(path.to_string()));
    }
    if path == "/" {
        return Ok("/".to_string());
    }
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(DirSpaceQueryError::Path(path.to_string()));
    }
    Ok(trimmed.to_string())
}

/// Resolve a normalized absolute directory path to its inode id under the
/// current in-memory tree. Caller must hold the `fs_dir` read lock.
fn resolve_dir_id(fs_dir: &crate::master::meta::FsDir, path: &str) -> CommonResult<i64> {
    let root = fs_dir.root_ptr();
    let inp = crate::master::meta::inode::InodePath::resolve(root, path, fs_dir.store_ref())?;
    let last = inp.get_last_inode();
    let last = match last {
        Some(last) => last,
        None => return err_box!("path {} does not exist", path),
    };
    let view = last.as_ref();
    if !view.is_dir() {
        return err_box!("path {} is not a directory", path);
    }
    Ok(view.id())
}
