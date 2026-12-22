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

//! Immutable dir-space generation store.
//!
//! The store publishes fully built [`DirSpaceSnapshot`] generations produced by
//! the scanner. A generation is assigned inside the publish critical section
//! and never mutated afterwards; readers clone an `Arc` out of the lock and
//! then read without any synchronization.
//!
//! Query selection: a validated tracked-point generation is only preferred
//! when it contains the queried inode and its generation is newer than the
//! current global generation; otherwise the query falls back to the global
//! snapshot. When no published snapshot contains the inode, [`SnapshotMiss`]
//! is returned — zero-valued results are never fabricated.

use super::types::{DirSpaceSnapshot, SnapshotSource};
use std::collections::HashMap;
use std::sync::Arc;

/// The reason a query could not be served from any published snapshot.
///
/// Returned only when the queried inode is not contained in any usable
/// snapshot (or none has been published yet). Callers translate this into the
/// wire-level `SnapshotNotReady` error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMiss {
    /// No usable snapshot has been published yet.
    NoSnapshot,
    /// A snapshot exists but does not contain the queried inode, e.g. the
    /// directory was created or moved in after the generation was built.
    NotInSnapshot,
}

/// Query outcome: the selected immutable generation plus its source.
#[derive(Debug, Clone)]
pub struct DirSpaceQueryResult {
    pub dir_id: i64,
    pub snapshot: Arc<DirSpaceSnapshot>,
    pub source: SnapshotSource,
}

/// Publishes immutable global and tracked-point dir-space generations.
///
/// Internals are guarded by a single `parking_lot::RwLock`; publish takes the
/// write lock, assigns the next monotonically increasing generation, and swaps
/// an `Arc`. Query takes the read lock, selects a snapshot and clones the
/// `Arc` — the snapshot contents are then read lock-free.
pub struct DirSpaceSnapshotStore {
    inner: parking_lot::RwLock<StoreInner>,
}

struct StoreInner {
    next_generation: u64,
    global: Option<Arc<DirSpaceSnapshot>>,
    points: HashMap<String, Arc<DirSpaceSnapshot>>,
}

impl DirSpaceSnapshotStore {
    pub fn new() -> Self {
        Self {
            inner: parking_lot::RwLock::new(StoreInner {
                next_generation: 1,
                global: None,
                points: HashMap::new(),
            }),
        }
    }

    /// Publishes a fully built global snapshot.
    ///
    /// The generation is assigned inside the write-lock critical section, so
    /// published generations are strictly monotonic across global and point
    /// publications. `snapshot.meta.generation` is overwritten here; any value
    /// carried on an unpublished scanner product is ignored.
    pub fn publish_global(&self, mut snapshot: DirSpaceSnapshot) -> Arc<DirSpaceSnapshot> {
        let mut inner = self.inner.write();
        snapshot.meta.generation = inner.next_generation;
        inner.next_generation += 1;
        let snapshot = Arc::new(snapshot);
        inner.global = Some(Arc::clone(&snapshot));
        snapshot
    }

    /// Publishes a fully built tracked-point snapshot for `root_path`.
    ///
    /// The caller (manager) is responsible for path normalization and for
    /// verifying that `snapshot.root_id` matches the current resolution of
    /// `root_path`; the store only accepts already-validated point paths.
    /// Republishing over the same path atomically replaces the old generation.
    pub fn publish_point(
        &self,
        root_path: &str,
        mut snapshot: DirSpaceSnapshot,
    ) -> Arc<DirSpaceSnapshot> {
        let mut inner = self.inner.write();
        snapshot.meta.generation = inner.next_generation;
        inner.next_generation += 1;
        let snapshot = Arc::new(snapshot);
        inner.points.insert(root_path.to_string(), snapshot.clone());
        snapshot
    }

    /// Drops the global snapshot so queries stop serving it.
    pub fn clear_global(&self) -> bool {
        self.inner.write().global.take().is_some()
    }

    pub(super) fn retain_points(&self, paths: &std::collections::HashSet<String>) {
        self.inner
            .write()
            .points
            .retain(|path, _| paths.contains(path));
    }

    /// Removes a tracked point so its last generation is never selected again.
    /// Returns whether a point existed for the path.
    pub fn remove_point(&self, root_path: &str) -> bool {
        self.inner.write().points.remove(root_path).is_some()
    }

    /// Returns the current global snapshot, if one has been published.
    pub fn global(&self) -> Option<Arc<DirSpaceSnapshot>> {
        self.inner.read().global.clone()
    }

    /// Returns the published point snapshot for `root_path`, if any.
    pub fn point(&self, root_path: &str) -> Option<Arc<DirSpaceSnapshot>> {
        self.inner.read().points.get(root_path).cloned()
    }

    /// Snapshot of the currently published tracked points (path -> newest
    /// generation). Used by the manager to select point candidates and by
    /// metrics aggregation; the returned snapshots are immutable.
    pub fn points(&self) -> HashMap<String, Arc<DirSpaceSnapshot>> {
        self.inner.read().points.clone()
    }

    pub(crate) fn generation(&self) -> u64 {
        self.inner.read().next_generation
    }

    // Admission runs under the namespace write lock. Probe only ancestor points.
    pub(crate) fn quota_snapshot(&self, id: i64, path: &str) -> Option<Arc<DirSpaceSnapshot>> {
        let inner = self.inner.read();
        std::path::Path::new(path)
            .ancestors()
            .filter_map(|p| inner.points.get(p.to_str()?))
            .chain(inner.global.iter())
            .filter(|s| s.quotas.contains_key(&id))
            .max_by_key(|s| s.meta.generation)
            .cloned()
    }

    pub(crate) fn quota_snapshots(&self) -> HashMap<i64, Arc<DirSpaceSnapshot>> {
        let inner = self.inner.read();
        let mut latest = HashMap::new();
        for snapshot in inner.global.iter().chain(inner.points.values()) {
            for &id in snapshot.quotas.keys() {
                let current = latest.entry(id).or_insert_with(|| snapshot.clone());
                if current.meta.generation < snapshot.meta.generation {
                    *current = snapshot.clone();
                }
            }
        }
        latest
    }

    /// Resolves a query against the published snapshots.
    ///
    /// `validated_point_path` must be the normalized tracked-point path that
    /// was already verified (by the manager) to be the longest component-level
    /// prefix of the queried path and to still resolve to the point's root
    /// inode id. The store then prefers that point only when it actually
    /// contains `dir_id` and is newer than the global generation; otherwise it
    /// falls back to global. When neither snapshot contains the inode, a
    /// [`SnapshotMiss`] is returned.
    pub fn query(
        &self,
        dir_id: i64,
        validated_point_path: Option<&str>,
    ) -> Result<DirSpaceQueryResult, SnapshotMiss> {
        let inner = self.inner.read();

        let point = validated_point_path
            .and_then(|path| inner.points.get(path))
            .map(Arc::clone);
        let global = inner.global.clone();

        // Prefer a validated point when it contains the inode and is newer
        // than global. Timestamps are display-only; generation decides ordering.
        if let Some(point) = &point {
            let newer_than_global = match &global {
                Some(global) => point.meta.generation > global.meta.generation,
                None => true,
            };
            if newer_than_global && point.entries.contains_key(&dir_id) {
                return Ok(DirSpaceQueryResult {
                    dir_id,
                    source: point.source,
                    snapshot: point.clone(),
                });
            }
        }

        if let Some(global) = global {
            if global.entries.contains_key(&dir_id) {
                return Ok(DirSpaceQueryResult {
                    dir_id,
                    source: global.source,
                    snapshot: global,
                });
            }
            // A global generation exists but does not cover this inode; do not
            // fall back to an older point generation, and never fabricate a
            // zero-valued result.
            return Err(SnapshotMiss::NotInSnapshot);
        }

        // No global yet: a validated point that contains the inode may serve
        // the query on its own.
        match point {
            Some(point) if point.entries.contains_key(&dir_id) => Ok(DirSpaceQueryResult {
                dir_id,
                source: point.source,
                snapshot: point,
            }),
            _ => Err(SnapshotMiss::NoSnapshot),
        }
    }
}

impl Default for DirSpaceSnapshotStore {
    fn default() -> Self {
        Self::new()
    }
}
