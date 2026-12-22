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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::meta::inode::ROOT_INODE_ID;

    fn baseline_recursive(
        root: i64,
        children: &HashMap<i64, Vec<i64>>,
        direct: &HashMap<i64, DirAgg>,
    ) -> (DirAgg, HashMap<i64, DirAgg>) {
        fn dfs(
            id: i64,
            children: &HashMap<i64, Vec<i64>>,
            direct: &HashMap<i64, DirAgg>,
            memo: &mut HashMap<i64, DirAgg>,
        ) -> DirAgg {
            if let Some(v) = memo.get(&id) {
                return *v;
            }
            let mut agg = direct.get(&id).copied().unwrap_or(DirAgg::empty_dir());
            if let Some(kids) = children.get(&id) {
                for &child in kids {
                    let child_agg = dfs(child, children, direct, memo);
                    agg.merge(&child_agg).unwrap();
                }
            }
            memo.insert(id, agg);
            agg
        }
        let mut memo = HashMap::new();
        let root_agg = dfs(root, children, direct, &mut memo);
        memo.remove(&root);
        (root_agg, memo)
    }

    fn build_from_edges(
        root: i64,
        max_dirs: u64,
        max_depth: u32,
        dirs: &[(i64, i64)],
        files: &[(i64, i64, u8)],
    ) -> CommonResult<AggregationOutput> {
        let mut agg = SubtreeAggregator::new(root, max_dirs, max_depth);
        for &(d, p) in dirs {
            agg.add_dir(d, p)?;
        }
        for &(p, len, replicas) in files {
            agg.add_file(p, len, replicas)?;
        }
        agg.build()
    }

    #[test]
    fn empty_root() {
        let out = build_from_edges(ROOT_INODE_ID, 1_000_000, 1024, &[], &[]).unwrap();
        assert_eq!(out.root.logical_bytes, 0);
        assert_eq!(out.root.file_count, 0);
        assert_eq!(out.root.directory_count, 1);
        assert!(out.entries.is_empty());
    }

    #[test]
    fn wide_tree_and_deep_tree() {
        let mut dirs = Vec::new();
        for i in 0..50 {
            dirs.push((10_000 + i, ROOT_INODE_ID));
        }
        let mut files = vec![(ROOT_INODE_ID, 10_i64, 1_u8)];
        for i in 0..50 {
            files.push((10_000 + i, 100, 1));
        }
        let out = build_from_edges(ROOT_INODE_ID, 1_000_000, 1024, &dirs, &files).unwrap();
        assert_eq!(out.root.file_count, 51);
        assert_eq!(out.root.directory_count, 51);

        let mut chain_dirs = Vec::new();
        let mut chain_files = Vec::new();
        let mut parent = ROOT_INODE_ID;
        for depth in 0..500 {
            let id = 20_000 + depth;
            chain_dirs.push((id, parent));
            chain_files.push((id, 1, 1));
            parent = id;
        }
        let deep =
            build_from_edges(ROOT_INODE_ID, 1_000_000, 1024, &chain_dirs, &chain_files).unwrap();
        assert_eq!(deep.root.directory_count, 501);
        assert_eq!(deep.root.file_count, 500);
    }

    #[test]
    fn hard_link_double_count() {
        let dirs = [(2001, ROOT_INODE_ID), (2002, ROOT_INODE_ID)];
        let files = [(2001, 50, 2), (2002, 50, 1)];
        let out = build_from_edges(ROOT_INODE_ID, 1_000_000, 1024, &dirs, &files).unwrap();
        assert_eq!(out.root.file_count, 2);
        assert_eq!(out.root.logical_bytes, 100);
        assert_eq!(out.root.replicated_bytes, 150);
    }

    #[test]
    fn orphan_self_edge_and_cycle() {
        let mut agg = SubtreeAggregator::new(ROOT_INODE_ID, 1_000_000, 1024);
        agg.add_dir(5, 5).unwrap();
        agg.add_dir(6, 99).unwrap();
        agg.add_file(99, 10, 1).unwrap();
        agg.add_dir(7, 8).unwrap();
        agg.add_dir(8, 7).unwrap();
        let out = agg.build().unwrap();
        assert!(out.stats.degraded);
        assert!(out.stats.anomaly_count >= 2);
        assert_eq!(out.root.directory_count, 1);
    }

    #[test]
    fn max_dirs_limit() {
        let dirs = [(2, ROOT_INODE_ID), (3, ROOT_INODE_ID)];
        let err = build_from_edges(ROOT_INODE_ID, 1, 1024, &dirs, &[]).unwrap_err();
        assert!(err.to_string().contains("MaxDirs"));
    }

    #[test]
    fn max_depth_limit() {
        let dirs = [(2, ROOT_INODE_ID), (3, 2)];
        let err = build_from_edges(ROOT_INODE_ID, 1_000_000, 1, &dirs, &[]).unwrap_err();
        assert!(err.to_string().contains("MaxDepth"));
    }

    #[test]
    fn matches_recursive_baseline() {
        let dirs = [(2, ROOT_INODE_ID), (3, 2), (4, 2), (5, ROOT_INODE_ID)];
        let files = [
            (2, 7, 1),
            (3, 11, 2),
            (4, 13, 1),
            (5, 17, 3),
            (ROOT_INODE_ID, 3, 1),
        ];
        let out = build_from_edges(ROOT_INODE_ID, 1_000_000, 1024, &dirs, &files).unwrap();

        let mut children = HashMap::new();
        for &(d, p) in &dirs {
            children.entry(p).or_insert_with(Vec::new).push(d);
        }
        let mut direct = HashMap::new();
        direct.insert(ROOT_INODE_ID, DirAgg::empty_dir());
        for &(d, p) in &dirs {
            direct.entry(d).or_insert_with(DirAgg::empty_dir);
            let _ = p;
        }
        for &(p, len, replicas) in &files {
            direct
                .entry(p)
                .or_insert_with(DirAgg::empty_dir)
                .add_file(len, replicas)
                .unwrap();
        }
        let (root_base, entries_base) = baseline_recursive(ROOT_INODE_ID, &children, &direct);
        assert_eq!(out.root, root_base);
        for (id, agg) in entries_base {
            assert_eq!(out.entries.get(&id), Some(&agg));
        }
    }

    #[test]
    fn overflow_on_merge() {
        let mut agg = DirAgg::empty_dir();
        agg.logical_bytes = u64::MAX;
        let err = agg.merge(&DirAgg {
            logical_bytes: 1,
            cache_bytes: 0,
            replicated_bytes: 0,
            file_count: 0,
            directory_count: 0,
        });
        assert!(err.is_err());
    }

    #[test]
    fn replicated_bytes_sum_per_file_replicas() {
        let out = build_from_edges(
            ROOT_INODE_ID,
            1_000_000,
            1024,
            &[],
            &[(ROOT_INODE_ID, 100, 3), (ROOT_INODE_ID, 50, 1)],
        )
        .unwrap();

        assert_eq!(out.root.logical_bytes, 150);
        assert_eq!(out.root.replicated_bytes, 350);
    }
}
