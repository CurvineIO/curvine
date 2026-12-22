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

use crate::master::meta::inode::InodePath;
use crate::master::space::{DirSpaceManager, DirSpaceSnapshot, SnapshotSource};
use curvine_error::{FsError, FsResult};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

impl DirSpaceSnapshot {
    /// Fail closed on degraded or stale-leadership snapshots; admission resumes
    /// only after a clean current-term scan publishes.
    pub(crate) fn matches_quota(&self, term: u64, epoch: u64) -> bool {
        !self.meta.degraded && self.term == term && self.config_epoch == epoch
    }

    pub(crate) fn quota_lifetime(&self, manager: &DirSpaceManager) -> Duration {
        let ms = match self.source {
            SnapshotSource::Global => manager.interval_ms(),
            _ => manager.point_interval_ms(),
        };
        Duration::from_millis(ms.saturating_mul(2))
    }
}

/// Serialized by fs_dir. Only outstanding fills have a per-file entry.
#[derive(Default)]
pub(crate) struct Admission {
    pub manager: Weak<DirSpaceManager>,
    // Derived from directory xattrs. Only quota roots need a cached scan path.
    pub roots: HashMap<i64, String>,
    pub active: bool,
    pub clock: Option<super::Clock>,
    pending: HashMap<i64, Reservation>,
    usage: HashMap<i64, Usage>,
    // Coalesce denied fills per snapshot, never queue individual requests.
    pub demand: HashMap<i64, (u64, u64)>,
}

pub(crate) struct Reservation {
    roots: Vec<i64>,
    bytes: u64,
}

#[derive(Default)]
struct Usage {
    releasing: Arc<AtomicU64>,
    active: u64,
    committed: u64,
    checkpoint: Option<(Instant, u64)>,
}

impl Usage {
    // A concurrent scan may miss a just-published file. Only retire bytes
    // checkpointed before the next scan started, even under continuous fills.
    fn outstanding(&mut self, started: Instant) -> u64 {
        if let Some((time, bytes)) = self.checkpoint {
            if time < started {
                self.committed -= bytes;
                self.checkpoint = None;
            }
        }
        if self.committed > 0 && self.checkpoint.is_none() {
            self.checkpoint = Some((Instant::now(), self.committed));
        }
        self.active.saturating_add(self.committed)
    }
}

/// The block map owns this charge until a matching ACK or full report.
/// Only in-flight deletes reference counters. No inode or path is retained.
pub(crate) struct ReleaseCharge {
    pub bytes: u32,
    roots: Arc<[Arc<AtomicU64>]>,
}
#[cfg(test)]
impl ReleaseCharge {
    pub(crate) fn test(bytes: u32) -> Self {
        Self {
            bytes,
            roots: Arc::from(Vec::new()),
        }
    }
}

impl Drop for ReleaseCharge {
    fn drop(&mut self) {
        for root in &*self.roots {
            root.fetch_sub(self.bytes as u64, Ordering::Relaxed);
        }
    }
}

impl Admission {
    pub fn reset(&mut self, roots: HashMap<i64, String>) {
        *self = Self {
            manager: self.manager.clone(),
            roots,
            ..Default::default()
        };
    }

    pub fn changed(&mut self) {
        if let Some(manager) = self.manager.upgrade() {
            manager.bump_config_epoch();
        }
        // Keep trashed paths for restore, without keeping a running policy.
        self.active = self
            .roots
            .values()
            .any(|path| !crate::master::meta::trash::is_reserved_path(path));
        if !self.active {
            let roots = std::mem::take(&mut self.roots);
            self.reset(roots);
        }
    }

    // A directory move also relocates every nested quota. Never walk its files.
    pub fn relocate(&mut self, src: &str, dst: &str, exchange: bool) {
        let mut changed = false;
        for path in self.roots.values_mut() {
            let contains = |prefix| curvine_model::cv_sub_path(prefix, path).is_some();
            let (from, to) = if contains(src) {
                (src, dst)
            } else if exchange && contains(dst) {
                (dst, src)
            } else {
                continue;
            };
            path.replace_range(..from.len(), to);
            changed = true;
        }
        if changed {
            self.changed();
        }
    }

    pub fn release_charge(&mut self, path: &InodePath) -> impl Fn(u32) -> ReleaseCharge + use<> {
        let roots: Arc<[_]> = path
            .get_inodes()
            .iter()
            .filter(|i| self.roots.contains_key(&i.id()))
            .map(|i| self.usage.entry(i.id()).or_default().releasing.clone())
            .collect();
        move |bytes: u32| {
            for root in &*roots {
                root.fetch_add(bytes as u64, Ordering::Relaxed);
            }
            ReleaseCharge {
                bytes,
                roots: roots.clone(),
            }
        }
    }

    /// Once per publication. Drop idle counters even if a quota was removed.
    pub(super) fn reconcile(
        &mut self,
        snapshots: &HashMap<i64, Arc<DirSpaceSnapshot>>,
        term: u64,
        epoch: u64,
    ) {
        self.usage.retain(|id, u| {
            let snapshot = snapshots.get(id);
            if let Some(s) = snapshot.filter(|s| s.matches_quota(term, epoch)) {
                u.outstanding(s.started);
            }
            u.active != 0
                || u.releasing.load(Ordering::Relaxed) != 0
                || (u.committed != 0 && snapshot.is_some())
        });
    }

    pub fn counters(&self, id: i64) -> (u64, u64) {
        self.usage.get(&id).map_or((0, 0), |u| {
            (
                u.active.saturating_add(u.committed),
                u.releasing.load(Ordering::Relaxed),
            )
        })
    }

    pub fn check(
        &mut self,
        path: &InodePath,
        opts: &curvine_model::CreateFileOpts,
        term: u64,
    ) -> FsResult<Option<Reservation>> {
        if opts.sync_ufs_meta || opts.ufs_len <= 0 || !self.active {
            return Ok(None);
        }
        let bytes = (opts.ufs_len as u64)
            .checked_mul(u64::from(opts.replicas))
            .ok_or_else(|| FsError::invalid_argument("cache reservation overflow"))?;
        let mut roots = Vec::new();
        let mut denied = Vec::new();
        let manager = std::cell::LazyCell::new(|| self.manager.upgrade());
        for inode in path.get_inodes() {
            let Some(limit) = inode.cache_quota() else {
                continue;
            };
            let id = inode.id();
            let unavailable = || FsError::storage_unavailable("cache quota usage unavailable");
            let manager = manager.as_ref().ok_or_else(unavailable)?;
            let root = self.roots.get(&id).ok_or_else(unavailable)?;
            let snapshot = manager
                .store()
                .quota_snapshot(id, root)
                .ok_or_else(unavailable)?;
            if !snapshot.matches_quota(term, manager.config_epoch())
                || snapshot.started.elapsed() >= snapshot.quota_lifetime(manager)
            {
                return Err(unavailable());
            }
            let used = snapshot
                .entries
                .get(&id)
                .ok_or_else(unavailable)?
                .cache_bytes;
            let usage = self.usage.entry(id).or_default();
            let outstanding = usage.outstanding(snapshot.started);
            // A snapshot overlapping an invalidation can still include those bytes.
            // Prefer a temporary double charge to reuse before the worker confirms.
            let releasing = usage.releasing.load(Ordering::Relaxed);
            if bytes
                > limit
                    .saturating_sub(used)
                    .saturating_sub(outstanding)
                    .saturating_sub(releasing)
            {
                if bytes > limit {
                    return Err(FsError::permission_denied(
                        "cache fill exceeds directory limit",
                    ));
                }
                // Reclaim only a resident deficit. Outstanding writes and pending
                // deletes are temporary and must never evict other files.
                denied.push((
                    id,
                    snapshot.meta.generation,
                    used.saturating_sub(limit - bytes),
                ));
            }
            roots.push(id);
        }
        // Publish only after every ancestor can fit the request on its own.
        if !denied.is_empty() {
            for (id, generation, deficit) in denied {
                if deficit > 0 {
                    let demand = self.demand.entry(id).or_default();
                    *demand = (*demand).max((generation, deficit));
                }
            }
            return Err(FsError::permission_denied("directory cache quota exceeded"));
        }
        Ok((!roots.is_empty()).then_some(Reservation { roots, bytes }))
    }

    pub fn reserve(&mut self, id: i64, reservation: Reservation) {
        self.finish(id, false);
        for root in &reservation.roots {
            self.usage.get_mut(root).unwrap().active += reservation.bytes;
        }
        self.pending.insert(id, reservation);
    }

    pub fn finish(&mut self, id: i64, committed: bool) {
        let Some(fill) = self.pending.remove(&id) else {
            return;
        };
        for root in fill.roots {
            let usage = self.usage.get_mut(&root).unwrap();
            usage.active -= fill.bytes;
            if committed {
                usage.committed += fill.bytes;
                usage
                    .checkpoint
                    .get_or_insert_with(|| (Instant::now(), usage.committed));
            }
        }
    }
}
