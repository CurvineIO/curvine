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

use super::types::{scan_error, AggregationStats, DirAgg, ScanAbortReason};
use curvine_core_error::CommonResult;
use std::collections::{hash_map::Entry, HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct AggregationOutput {
    pub root: DirAgg,
    pub entries: HashMap<i64, DirAgg>,
    pub stats: AggregationStats,
}

pub struct SubtreeAggregator {
    root_id: i64,
    max_dirs: u64,
    max_depth: u32,
    dir_parent: HashMap<i64, i64>,
    children: HashMap<i64, Vec<i64>>,
    direct: HashMap<i64, DirAgg>,
    pub(super) stats: AggregationStats,
}

impl SubtreeAggregator {
    pub fn new(root_id: i64, max_dirs: u64, max_depth: u32) -> Self {
        let mut direct = HashMap::new();
        direct.insert(root_id, DirAgg::empty_dir());
        Self {
            root_id,
            max_dirs,
            max_depth,
            dir_parent: HashMap::new(),
            children: HashMap::new(),
            direct,
            stats: AggregationStats::default(),
        }
    }

    fn direct_mut(&mut self, id: i64) -> &mut DirAgg {
        self.direct.entry(id).or_insert_with(DirAgg::empty_dir)
    }

    pub fn add_dir(&mut self, dir_id: i64, parent_id: i64) -> CommonResult<()> {
        self.insert_dir(dir_id, parent_id);
        Ok(())
    }

    /// Only the first incoming edge may enqueue a directory. The root has none.
    pub(super) fn insert_dir(&mut self, dir_id: i64, parent_id: i64) -> bool {
        if dir_id != self.root_id && dir_id != parent_id {
            if let Entry::Vacant(entry) = self.dir_parent.entry(dir_id) {
                entry.insert(parent_id);
                self.children.entry(parent_id).or_default().push(dir_id);
                self.direct_mut(dir_id);
                self.direct_mut(parent_id);
                return true;
            }
        }
        self.stats.record_anomaly(1);
        false
    }

    pub fn add_file(&mut self, parent_id: i64, len: i64, replicas: u8) -> CommonResult<()> {
        self.direct_mut(parent_id).add_file(len, replicas)
    }

    pub(super) fn account_file(
        &mut self,
        parent: i64,
        len: i64,
        replicas: u8,
        cached: u64,
    ) -> CommonResult<()> {
        if len < 0 {
            self.stats.record_anomaly(1);
        }
        let entry = self.direct_mut(parent);
        if cached != 0 {
            entry.add_cache_bytes(cached)?;
        }
        entry.add_file(len, replicas)
    }

    pub fn build(mut self) -> CommonResult<AggregationOutput> {
        // A unique parent and no incoming root edge make the reachable graph a tree.
        // Use the queue itself as the merge order, with no second traversal or copy.
        let mut order = vec![self.root_id];
        let mut start = 0;
        let mut depth = 0;
        while start < order.len() {
            if depth >= self.max_depth {
                return Err(scan_error(
                    ScanAbortReason::Limit,
                    format!("dir-space MaxDepth limit {} exceeded", self.max_depth),
                ));
            }
            let end = order.len();
            for i in start..end {
                if let Some(children) = self.children.get(&order[i]) {
                    order.extend_from_slice(children);
                }
            }
            start = end;
            depth += 1;
        }
        if order.len() as u64 > self.max_dirs {
            return Err(scan_error(
                ScanAbortReason::Limit,
                format!(
                    "dir-space MaxDirs limit {} exceeded (observed {})",
                    self.max_dirs,
                    order.len()
                ),
            ));
        }
        if order.len() < self.direct.len() {
            self.stats
                .record_anomaly((self.direct.len() - order.len()) as u64);
            let reachable: HashSet<_> = order.iter().copied().collect();
            self.direct.retain(|id, _| reachable.contains(id));
        }
        for id in order.into_iter().skip(1).rev() {
            let child = self.direct[&id];
            let parent = self.dir_parent[&id];
            self.direct.get_mut(&parent).unwrap().merge(&child)?;
        }
        Ok(AggregationOutput {
            root: self.direct.remove(&self.root_id).unwrap(),
            entries: self.direct,
            stats: self.stats,
        })
    }
}
