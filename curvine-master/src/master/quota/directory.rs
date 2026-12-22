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

use super::QuotaManager;
use crate::master::meta::{inode::InodePath, trash};
use crate::master::space::DirSpaceManager;
use curvine_error::FsResult;
use curvine_model::ListOptions;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Single heartbeat consumer. Keep only over-limit roots, not whole snapshots.
#[derive(Default)]
pub(super) struct DirectoryScan {
    cursors: HashMap<i64, Cursor>,
    /// Bytes released from the current snapshot generation per quota root.
    released: HashMap<i64, (u64, u64)>,
    version: (u64, u64, u64),
    last_root: Option<i64>,
}

#[derive(Default)]
struct Cursor {
    generation: u64,
    stack: Vec<(i64, Option<String>)>,
    limit: u64,
    remaining: u64,
    changed: Option<Instant>,
    expires: Option<Instant>,
    depth: usize,
    pending: Vec<i64>,
    second_pass: bool,
    deferred: bool,
}

impl Cursor {
    /// Depth-first continuation. Only names and ids survive dropping fs_dir.
    fn page(&mut self, quota: &QuotaManager, root: i64, limit: usize) -> FsResult<usize> {
        let Some((id, after)) = self.stack.last_mut() else {
            return Ok(1);
        };
        let dir = quota.fs.fs_dir.read();
        let path = dir.get_inode_path(*id)?;
        let resolved = InodePath::resolve(dir.root_ptr(), &path, &dir.store)?;
        let parent = resolved.get_last_inode().filter(|i| {
            i.id() == *id
                && !trash::is_trash_path(&path)
                && resolved.get_inodes().iter().any(|i| i.id() == root)
        });
        let Some(parent) = parent else {
            self.stack.pop();
            return Ok(1);
        };
        let (children, more) = parent.as_dir_ref()?.list_options(&ListOptions {
            start_after: after.take(),
            limit: Some(limit),
        });
        let count = children.len();
        if more {
            *after = children.last().map(|child| child.name().to_owned());
        } else {
            self.stack.pop();
        }
        // Push in reverse so both stacks pop in listing order.
        for child in children.into_iter().rev() {
            if child.is_dir() {
                self.stack.push((child.id(), None));
            } else if !self.second_pass
                && dir
                    .admission
                    .clock
                    .as_ref()
                    .is_some_and(|clock| clock.take(child.id()))
            {
                self.deferred = true;
            } else {
                self.pending.push(child.id());
            }
        }
        // Pending files consume their slot when examined, including on resume.
        Ok(count.max(1) - self.pending.len())
    }
}

impl DirectoryScan {
    fn refresh(&mut self, quota: &QuotaManager, manager: &DirSpaceManager, term: u64) {
        let version = (term, manager.config_epoch(), manager.store().generation());
        let published = self.version != version;
        if !published && quota.fs.fs_dir.read().admission.demand.is_empty() {
            return;
        }
        let new_term = self.version.0 != term;
        if new_term {
            *self = Self::default();
        }
        self.version = version;
        let snapshots = manager.store().quota_snapshots();
        let generations: HashMap<i64, u64> = snapshots
            .iter()
            .filter(|(_, snapshot)| snapshot.matches_quota(term, version.1))
            .map(|(&root, snapshot)| (root, snapshot.meta.generation))
            .collect();
        self.released
            .retain(|root, (generation, _)| generations.get(root) == Some(generation));
        for (&root, &generation) in &generations {
            self.released.entry(root).or_insert((generation, 0));
        }
        let demand = {
            let mut dir = quota.fs.fs_dir.write();
            let admission = &mut dir.admission;
            if !admission.active || manager.config_epoch() != version.1 {
                return;
            }
            if published {
                admission.reconcile(&snapshots, term, version.1);
                if new_term || admission.clock.is_none() {
                    admission.clock = Some(crate::master::quota::Clock::new());
                }
            }
            std::mem::take(&mut admission.demand)
        };
        self.cursors.retain(|root, _| {
            snapshots
                .get(root)
                .is_some_and(|s| s.matches_quota(term, version.1))
        });
        for (root, snapshot) in snapshots {
            let generation = snapshot.meta.generation;
            if !snapshot.matches_quota(term, version.1) {
                continue;
            }
            let limit = snapshot.quotas[&root];
            let used = snapshot
                .entries
                .get(&root)
                .map_or(0, |entry| entry.cache_bytes);
            let deficit = demand
                .get(&root)
                .filter(|(g, _)| *g == generation)
                .map_or(0, |(_, bytes)| *bytes);
            let target = deficit.max(used.saturating_sub(limit - limit.div_ceil(20)));
            let released = self
                .released
                .get(&root)
                .filter(|(g, _)| *g == generation)
                .map_or(0, |(_, bytes)| *bytes);
            if let Some(cursor) = self
                .cursors
                .get_mut(&root)
                .filter(|cursor| cursor.generation == generation)
            {
                // Same snapshot: only add demand net of bytes already released.
                let wanted = target.saturating_sub(released);
                cursor.remaining = cursor.remaining.max(wanted);
                if cursor.remaining > 0 && cursor.stack.is_empty() && cursor.pending.is_empty() {
                    cursor.stack.push((root, None));
                    cursor.deferred = false;
                    cursor.second_pass = false;
                }
                continue;
            }
            // A repeated miss cannot restart a plan from the same snapshot.
            if used <= limit && deficit == 0 {
                self.cursors.remove(&root);
                continue;
            }
            let cursor = self.cursors.entry(root).or_default();
            // A later publication can still include a removal made during its scan.
            if cursor.changed.is_some_and(|t| t >= snapshot.started) {
                cursor.remaining = 0;
                continue;
            }
            cursor.expires = snapshot
                .started
                .checked_add(snapshot.quota_lifetime(manager));
            cursor.remaining = 0;
            // Renames and removals invalidate the epoch. Recheck ownership under
            // the namespace write lock at release, after the asynchronous UFS probe.
            let dir = quota.fs.fs_dir.read();
            let Some(path) = dir.admission.roots.get(&root) else {
                continue;
            };
            if trash::is_trash_path(path) {
                continue;
            }
            cursor.depth = path.bytes().filter(|b| *b == b'/').count() + usize::from(path != "/");
            cursor.generation = generation;
            cursor.limit = limit;
            cursor.remaining = target.saturating_sub(released);
            if cursor.stack.is_empty() && cursor.pending.is_empty() {
                cursor.stack.push((root, None));
                cursor.deferred = false;
                cursor.second_pass = false;
            }
        }
    }

    pub(super) async fn run(&mut self, quota: &QuotaManager, term: u64) -> i64 {
        let manager = {
            let dir = quota.fs.fs_dir.read();
            dir.admission
                .manager
                .upgrade()
                .filter(|_| dir.admission.active)
        };
        let Some(manager) = manager else {
            *self = Self::default();
            return 0;
        };
        self.refresh(quota, &manager, term);
        let mut roots: Vec<_> = self
            .cursors
            .iter()
            .filter(|(_, c)| c.remaining > 0)
            .map(|(&id, c)| (std::cmp::Reverse(c.depth), id))
            .collect();
        // Resume at the next peer on each tick, retaining child-before-parent order.
        roots.sort_unstable_by_key(|&(depth, id)| {
            (depth, self.last_root.is_some_and(|last| id <= last), id)
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut budget = quota.eviction_conf.scan_limit();
        let monitor = &quota.fs.master_monitor;
        let current = || {
            manager.config_epoch() == self.version.1
                && manager.store().generation() == self.version.2
        };
        let running =
            || Instant::now() < deadline && monitor.serving_term() == Some(term) && current();
        let mut owners = Vec::new();
        let mut total = 0i64;
        for (_, root) in roots {
            if budget == 0 || Instant::now() >= deadline {
                break;
            }
            self.last_root = Some(root);
            while budget > 0 {
                if !running() {
                    return total;
                }
                let cursor = self.cursors.get_mut(&root).unwrap();
                if cursor.remaining == 0 || cursor.expires.is_none_or(|end| Instant::now() >= end) {
                    cursor.remaining = 0;
                    break;
                }
                if cursor.pending.is_empty() {
                    match cursor.page(quota, root, budget.min(128)) {
                        Ok(count) => budget -= count,
                        Err(_) => {
                            log::warn!("quota scan interrupted root={root}");
                            cursor.stack.pop();
                            budget -= 1;
                            break;
                        }
                    }
                }
                if let Some(id) = cursor.pending.pop() {
                    budget -= 1;
                    let limit = cursor.limit;
                    let expires = cursor.expires;
                    owners.clear();
                    let released = quota
                        .release(id, term, |path| {
                            let mut valid = false;
                            for node in path.get_inodes() {
                                if node.id() == root {
                                    valid = node.cache_quota() == Some(limit);
                                }
                                if node.cache_quota().is_some() {
                                    owners.push(node.id());
                                }
                            }
                            valid && expires.is_some_and(|end| Instant::now() < end) && current()
                        })
                        .await;
                    match released {
                        Ok(Some(bytes)) if bytes > 0 => {
                            total = total.saturating_add(bytes);
                            for owner in &owners {
                                if let Some((_, released)) = self.released.get_mut(owner) {
                                    *released = released.saturating_add(bytes as u64);
                                }
                                if let Some(cursor) = self.cursors.get_mut(owner) {
                                    cursor.changed = Some(Instant::now());
                                    cursor.remaining =
                                        cursor.remaining.saturating_sub(bytes as u64);
                                }
                            }
                        }
                        Err(_) => log::warn!(
                            "quota verification or release failed root={root} inode={id}"
                        ),
                        _ => (),
                    }
                }
                let cursor = self.cursors.get_mut(&root).unwrap();
                if cursor.remaining > 0 && cursor.stack.is_empty() && cursor.pending.is_empty() {
                    if cursor.deferred && !cursor.second_pass {
                        cursor.second_pass = true;
                        cursor.stack.push((root, None));
                    } else {
                        log::info!(
                            "directory quota exhausted root={root} limit={} shortfall={}",
                            cursor.limit,
                            cursor.remaining
                        );
                        cursor.remaining = 0;
                    }
                }
            }
        }
        total
    }
}
