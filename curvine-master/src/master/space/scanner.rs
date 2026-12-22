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

//! Global and tracked-directory scans over one RocksDB metadata snapshot.
//!
//! The scanner walks the `inodes` and `edges` column families of a single
//! consistent read view (see `InodeStoreSnapshot`, Task 2), turns each record
//! into a compact fact ([`InodeFact`]) and feeds the Task 1
//! [`SubtreeAggregator`] to produce one fully built, unpublished generation.
//!
//! Invariants (design doc §8):
//!
//! - The scanner never touches `fs_dir`, the in-memory tree, or any store
//!   clone beyond the single-round [`MetadataScanLease`] it is handed; its
//!   product never carries a generation (the store assigns one on publish).
//! - Deadline, master role and lease cancellation are checked cooperatively
//!   every [`CHECK_INTERVAL`] records (and at each pass start) so a pending
//!   Raft snapshot restore is observed promptly.
//! - Unrecoverable problems (corrupt inode bytes, unparseable keys, oversized
//!   records, resource limits, overflow) fail the whole round; ignorable
//!   problems (missing edge target, negative length) only mark the output
//!   degraded and count as anomalies.
//! - No partial result is ever returned: either a complete
//!   [`UnpublishedSnapshot`] or an error, so the publisher can keep the last
//!   good generation.

use std::collections::HashMap;
use std::time::Instant;

use curvine_core_error::{err_box, try_err, CommonResult};
use curvine_rocksdb::RocksUtils;
use curvine_runtime::common::LocalTime;

use super::agg::{AggregationOutput, SubtreeAggregator};
use super::types::{scan_error, AggregationStats, DirAgg, ScanAbortReason, SnapshotSource};
use crate::master::meta::inode::{InodeView, ROOT_INODE_ID};
use crate::master::meta::store::InodeStoreSnapshot;
use crate::master::space::scan_lease::MetadataScanLease;
use crate::master::MetadataCodec;

/// Cooperative checks (deadline / role / lease cancellation) run every this
/// many records.
const CHECK_INTERVAL: u64 = 4096;

/// Per-record size guard against corrupted or adversarial edge values.
const MAX_EDGE_VALUE_BYTES: usize = 16 * 1024 * 1024;

/// Compact per-inode fact kept during a scan. Never a full `InodeView`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InodeFact {
    pub is_dir: bool,
    pub logical_len: i64,
    /// Replica factor of a file inode; directories and other inode kinds
    /// contribute no replicated bytes.
    pub replicas: u8,
    // Use the existing padding. Only large, partially resident files need
    // another lookup in the same snapshot when their namespace edge arrives.
    cache_bytes: u32,
    full_copies: u16,
}

const _: () = assert!(std::mem::size_of::<InodeFact>() <= 16);

/// Resource limits for one scan round.
#[derive(Debug, Clone, Copy)]
pub struct ScanLimits {
    pub max_inodes: u64,
    pub max_edges: u64,
    pub max_dirs: u64,
    pub max_depth: u32,
    /// Upper bound on the estimated resident memory of scan-time structures.
    pub memory_budget_bytes: u64,
    /// Upper bound on a single serialized inode record.
    pub max_inode_record_bytes: u64,
}

impl ScanLimits {
    /// Soft proxy for scan bookkeeping: coarse inode/dir/edge weights checked
    /// every [`CHECK_INTERVAL`] records. Allocator and RocksDB overhead are not
    /// modeled exactly, so size the budget with margin.
    pub fn estimated_bytes(&self, inode_count: u64, dir_count: u64, edge_count: u64) -> u64 {
        inode_count
            .saturating_mul(std::mem::size_of::<InodeFact>() as u64)
            .saturating_add(dir_count.saturating_mul(48))
            .saturating_add(edge_count.saturating_mul(32))
    }
}

/// Cooperative cancellation and resource context for one scan round.
/// Not `Clone`/`Debug`: the per-round callback keeps it intentionally opaque.
pub struct ScanContext {
    /// Monotonic deadline (`Instant`-based) for the whole round.
    pub deadline: Instant,
    /// Returns the current master role; a scan aborts as soon as it turns
    /// `false` (role lost / standby).
    pub is_active: Box<dyn Fn() -> bool + Send + Sync>,
    /// Scope resource limits.
    pub limits: ScanLimits,
}

/// A fully built scanner product, not yet published.
///
/// `entries` maps every reachable directory inode id (root excluded) to its
/// recursive aggregate; the root aggregate is carried separately so the
/// publisher can merge it into a `DirSpaceSnapshot`.
#[derive(Debug, Clone)]
pub struct UnpublishedSnapshot {
    pub source: SnapshotSource,
    pub root_id: i64,
    pub root: DirAgg,
    pub entries: HashMap<i64, DirAgg>,
    pub quotas: HashMap<i64, u64>,
    pub started_ms: i64,
    pub finished_ms: i64,
    pub inode_count: u64,
    pub edge_count: u64,
    pub stats: AggregationStats,
}

/// Scans one RocksDB metadata snapshot into a complete dir-space generation.
pub struct GlobalScanner;

/// BFS dir-space scanner rooted at one tracked directory inode.
pub struct PointScanner;

impl PointScanner {
    /// Scan the subtree reachable from `root_id` within one metadata snapshot.
    ///
    /// Path resolution happens before this call; the scanner only reads
    /// RocksDB via `lease`. Sibling subtrees and nodes outside the BFS
    /// closure are never visited.
    pub fn scan(
        lease: &MetadataScanLease,
        root_id: i64,
        context: &ScanContext,
    ) -> CommonResult<UnpublishedSnapshot> {
        ScanState::scan(lease, context, Some(root_id))
    }
}

impl GlobalScanner {
    pub fn scan(
        lease: &MetadataScanLease,
        context: &ScanContext,
    ) -> CommonResult<UnpublishedSnapshot> {
        ScanState::scan(lease, context, None)
    }
}

struct ScanState<'a> {
    context: &'a ScanContext,
    source: SnapshotSource,
    // Only the global two-pass scan inserts facts. Point scans aggregate each edge directly.
    facts: HashMap<i64, InodeFact>,
    aggregator: SubtreeAggregator,
    quotas: HashMap<i64, u64>,
    inode_count: u64,
    edge_count: u64,
    dir_count: u64,
}

impl<'a> ScanState<'a> {
    fn scan(
        lease: &MetadataScanLease,
        context: &'a ScanContext,
        point: Option<i64>,
    ) -> CommonResult<UnpublishedSnapshot> {
        let started_ms = now_ms();
        let reader = lease.snapshot_reader()?;
        let root_id = point.unwrap_or(ROOT_INODE_ID);
        let source = if point.is_some() {
            SnapshotSource::TrackedPoint
        } else {
            SnapshotSource::Global
        };
        let limits = context.limits;
        let mut scan = Self {
            context,
            source,
            facts: HashMap::new(),
            quotas: HashMap::new(),
            aggregator: SubtreeAggregator::new(root_id, limits.max_dirs, limits.max_depth),
            // Global scans count the root in the inode pass; BFS counts its root here.
            inode_count: u64::from(point.is_some()),
            edge_count: 0,
            dir_count: u64::from(point.is_some()),
        };
        if let Some(id) = point {
            scan.check_cooperative(lease)?;
            scan.run_bfs(id, &reader, lease)?;
        } else {
            scan.scan_inodes(&reader, lease)?;
            scan.scan_edges(&reader, lease)?;
        }
        let AggregationOutput {
            root,
            entries,
            stats,
        } = scan.aggregator.build()?;
        scan.quotas
            .retain(|id, _| *id == root_id || entries.contains_key(id));
        drop(reader);
        Ok(UnpublishedSnapshot {
            source,
            root_id,
            root,
            entries,
            quotas: scan.quotas,
            stats,
            started_ms,
            finished_ms: now_ms(),
            inode_count: scan.inode_count,
            edge_count: scan.edge_count,
        })
    }

    fn check_cooperative(&self, lease: &MetadataScanLease) -> CommonResult<()> {
        if lease.is_cancelled() {
            return Err(scan_error(
                ScanAbortReason::Cancelled,
                "dir-space scan aborted: scan lease cancelled by restore",
            ));
        }
        if !(self.context.is_active)() {
            return Err(scan_error(
                ScanAbortReason::RoleLost,
                "dir-space scan aborted: master role lost",
            ));
        }
        if Instant::now() >= self.context.deadline {
            let scope = if self.source == SnapshotSource::Global {
                "global"
            } else {
                "point"
            };
            return Err(scan_error(
                ScanAbortReason::Timeout,
                format!("dir-space {} scan timed out", scope),
            ));
        }
        Ok(())
    }

    fn check_budget(&self) -> CommonResult<()> {
        let limits = self.context.limits;
        if self.inode_count > limits.max_inodes {
            return Err(scan_error(
                ScanAbortReason::Limit,
                format!("dir-space MaxInodes limit {} exceeded", limits.max_inodes),
            ));
        }
        if self.edge_count > limits.max_edges {
            return Err(scan_error(
                ScanAbortReason::Limit,
                format!("dir-space MaxEdges limit {} exceeded", limits.max_edges),
            ));
        }
        let estimated = limits.estimated_bytes(self.inode_count, self.dir_count, self.edge_count);
        if estimated > limits.memory_budget_bytes {
            return Err(scan_error(
                ScanAbortReason::Limit,
                format!(
                    "dir-space memory budget {} bytes exceeded (estimated {} bytes)",
                    limits.memory_budget_bytes, estimated
                ),
            ));
        }
        Ok(())
    }

    fn add_inode(&mut self) -> CommonResult<()> {
        self.inode_count = match self.inode_count.checked_add(1) {
            Some(v) => v,
            None => {
                return Err(scan_error(
                    ScanAbortReason::Limit,
                    "dir-space inode count overflow",
                ))
            }
        };
        Ok(())
    }

    fn run_bfs(
        &mut self,
        root_id: i64,
        reader: &InodeStoreSnapshot<'_>,
        lease: &MetadataScanLease,
    ) -> CommonResult<()> {
        use std::collections::VecDeque;

        const BATCH: usize = 256;
        let mut keys = Vec::with_capacity(BATCH);
        let mut queue = VecDeque::from([(root_id, 0u32)]);
        let root = reader
            .inode_records(&[root_id.to_be_bytes()])?
            .next()
            .transpose()?
            .flatten();
        let Some(record) = root else {
            return err_box!("dir-space scan: missing root {}", root_id);
        };
        let view = self.decode_inode(root_id, &record)?;
        if !view.is_dir() {
            return err_box!("dir-space scan: root {} is not a directory", root_id);
        }
        drop(record);

        while let Some((parent_id, depth)) = queue.pop_front() {
            let mut edges = reader.scan_children(parent_id)?;
            loop {
                self.check_cooperative(lease)?;
                keys.clear();
                for item in edges.by_ref().take(BATCH) {
                    let (_, value) = try_err!(item);
                    keys.push(self.child_id(&value)?.to_be_bytes());
                }
                self.check_budget()?;
                if keys.is_empty() {
                    break;
                }
                for (key, record) in keys.iter().zip(reader.inode_records(&keys)?) {
                    let child_id = i64::from_be_bytes(*key);
                    let Some(record) = record? else {
                        self.aggregator.stats.record_anomaly(1);
                        continue;
                    };
                    let view = self.decode_inode(child_id, &record)?;
                    self.add_inode()?;
                    let (fact, bytes) = inode_fact(&view, reader)?;
                    if fact.is_dir {
                        if !self.aggregator.insert_dir(child_id, parent_id) {
                            continue;
                        }
                        if depth.saturating_add(1) >= self.context.limits.max_depth {
                            return Err(scan_error(
                                ScanAbortReason::Limit,
                                format!(
                                    "dir-space MaxDepth limit {} exceeded",
                                    self.context.limits.max_depth
                                ),
                            ));
                        }
                        self.dir_count = match self.dir_count.checked_add(1) {
                            Some(v) => v,
                            None => {
                                return Err(scan_error(
                                    ScanAbortReason::Limit,
                                    "dir-space dir count overflow",
                                ))
                            }
                        };
                        queue.push_back((child_id, depth.saturating_add(1)));
                    } else {
                        self.aggregator.account_file(
                            parent_id,
                            fact.logical_len,
                            fact.replicas,
                            bytes,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    fn decode_inode(&mut self, id: i64, bytes: &[u8]) -> CommonResult<InodeView> {
        let limit = self.context.limits.max_inode_record_bytes;
        if bytes.len() as u64 > limit {
            return Err(scan_error(
                ScanAbortReason::Limit,
                format!(
                    "dir-space inode record of {} bytes exceeds limit {}",
                    bytes.len(),
                    limit
                ),
            ));
        }
        let view: InodeView = MetadataCodec::decode(bytes)?;
        if view.id() != id {
            return err_box!(
                "dir-space scan: inode key/value id mismatch (key {}, value {})",
                id,
                view.id()
            );
        }
        if let Some(limit) = view.cache_quota() {
            self.quotas.insert(id, limit);
        }
        Ok(view)
    }

    fn scan_inodes(
        &mut self,
        reader: &InodeStoreSnapshot<'_>,
        lease: &MetadataScanLease,
    ) -> CommonResult<()> {
        self.check_cooperative(lease)?;
        let iter = reader.scan_inodes()?;
        for item in iter {
            let (key, value) = try_err!(item);
            let id = inode_id_from_key(&key)?;
            let view = self.decode_inode(id, &value)?;
            let (mut fact, bytes) = inode_fact(&view, reader)?;
            fact.cache_bytes = u32::try_from(bytes).unwrap_or(u32::MAX);
            if fact.cache_bytes == u32::MAX
                && fact.logical_len > 0
                && bytes.is_multiple_of(fact.logical_len as u64)
            {
                fact.full_copies = u16::try_from(bytes / fact.logical_len as u64).unwrap_or(0);
            }

            if fact.is_dir {
                self.dir_count = match self.dir_count.checked_add(1) {
                    Some(v) => v,
                    None => {
                        return Err(scan_error(
                            ScanAbortReason::Limit,
                            "dir-space dir count overflow",
                        ))
                    }
                };
            }

            self.facts.insert(id, fact);
            self.add_inode()?;

            if self.inode_count.is_multiple_of(CHECK_INTERVAL) {
                self.check_budget()?;
                self.check_cooperative(lease)?;
            }
        }

        self.check_budget()
    }

    fn child_id(&mut self, value: &[u8]) -> CommonResult<i64> {
        if value.len() > MAX_EDGE_VALUE_BYTES {
            return Err(scan_error(
                ScanAbortReason::Limit,
                format!(
                    "dir-space edge value of {} bytes exceeds sanity limit",
                    value.len()
                ),
            ));
        }

        self.edge_count = match self.edge_count.checked_add(1) {
            Some(v) => v,
            None => {
                return Err(scan_error(
                    ScanAbortReason::Limit,
                    "dir-space edge count overflow",
                ))
            }
        };
        RocksUtils::i64_from_bytes(value)
    }

    fn scan_edges(
        &mut self,
        reader: &InodeStoreSnapshot<'_>,
        lease: &MetadataScanLease,
    ) -> CommonResult<()> {
        self.check_cooperative(lease)?;
        let iter = reader.scan_edges()?;

        for item in iter {
            let (key, value) = try_err!(item);

            let parent_id = edge_parent_from_key(&key)?;
            let child_id = self.child_id(&value)?;

            self.apply_edge(parent_id, child_id, reader)?;

            if self.edge_count.is_multiple_of(CHECK_INTERVAL) {
                self.check_budget()?;
                self.check_cooperative(lease)?;
            }
        }

        self.check_budget()
    }

    fn apply_edge(
        &mut self,
        parent_id: i64,
        child_id: i64,
        reader: &InodeStoreSnapshot<'_>,
    ) -> CommonResult<()> {
        // Negative inode ids are historical corruption; skip degraded.
        if parent_id < 0 || child_id < 0 {
            self.aggregator.stats.record_anomaly(1);
            return Ok(());
        }

        let Some(child_fact) = self.facts.get(&child_id).copied() else {
            // Edge to a missing inode: ignore, degrade.
            self.aggregator.stats.record_anomaly(1);
            return Ok(());
        };

        if child_fact.is_dir {
            self.aggregator.add_dir(child_id, parent_id)?;
        } else {
            // Hard links count once per namespace edge, with no exclusive cache charge.
            let bytes = match child_fact.cache_bytes {
                u32::MAX if child_fact.full_copies > 0 => {
                    child_fact.logical_len as u64 * child_fact.full_copies as u64
                }
                u32::MAX => {
                    let Some(view) = reader.get_inode(child_id)? else {
                        return err_box!("missing cache inode {} in snapshot", child_id);
                    };
                    inode_fact(&view, reader)?.1
                }
                n => u64::from(n),
            };
            self.aggregator.account_file(
                parent_id,
                child_fact.logical_len,
                child_fact.replicas,
                bytes,
            )?;
        }
        Ok(())
    }
}

fn now_ms() -> i64 {
    LocalTime::mills() as i64
}

/// Parse an inode record key (`i64 big-endian inode id`).
fn inode_id_from_key(key: &[u8]) -> CommonResult<i64> {
    if key.len() != 8 {
        return err_box!(
            "dir-space scan: unparseable inode key of {} bytes",
            key.len()
        );
    }
    RocksUtils::i64_from_bytes(key)
}

/// Parse an edge record key (`i64 big-endian parent id` + `child name`).
fn edge_parent_from_key(key: &[u8]) -> CommonResult<i64> {
    if key.len() < 8 {
        return err_box!(
            "dir-space scan: unparseable edge key of {} bytes",
            key.len()
        );
    }
    RocksUtils::i64_from_bytes(&key[..8])
}

fn inode_fact(view: &InodeView, reader: &InodeStoreSnapshot<'_>) -> CommonResult<(InodeFact, u64)> {
    let mut bytes = 0u64;
    let mut fact = InodeFact {
        is_dir: view.is_dir(),
        logical_len: 0,
        replicas: 0,
        cache_bytes: 0,
        full_copies: 0,
    };
    if let InodeView::File(file) = view {
        fact.logical_len = file.len;
        fact.replicas = file.replicas;
        // Shared inodes have no exclusive eviction owner. Do not charge the
        // same cache to each hard link or evict it from another tenant.
        if file.is_last_link() && file.storage_policy.both_exists() {
            for block in &file.blocks {
                let copies = match &block.locs {
                    Some(locs) => locs.len() as u64,
                    None => reader.replica_count(block.id)?,
                };
                bytes = match copies
                    .checked_mul(u64::from(block.len))
                    .and_then(|n| bytes.checked_add(n))
                {
                    Some(n) => n,
                    None => return err_box!("cache size overflow for inode {}", file.id),
                };
            }
        }
    }
    Ok((fact, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::meta::inode::ttl::TtlBucketList;
    use crate::master::meta::inode::{InodeDir, InodeFile};
    use crate::master::meta::store::{InodeStore, RocksInodeStore};
    use crate::master::meta::FsDir;
    use crate::master::Master;
    use curvine_rocksdb::DBConf;
    use curvine_runtime::common::Utils;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    fn limits() -> ScanLimits {
        ScanLimits {
            max_inodes: 1_000_000,
            max_edges: 1_000_000,
            max_dirs: 1_000_000,
            max_depth: 1024,
            memory_budget_bytes: 1 << 30,
            max_inode_record_bytes: 16 * 1024 * 1024,
        }
    }

    fn context(is_active: &Arc<AtomicBool>) -> ScanContext {
        let flag = Arc::clone(is_active);
        ScanContext {
            deadline: Instant::now() + Duration::from_secs(120),
            is_active: Box::new(move || flag.load(Ordering::SeqCst)),
            limits: limits(),
        }
    }

    fn new_store(name: &str) -> CommonResult<InodeStore> {
        Master::init_test_metrics();
        let conf = DBConf::new(Utils::test_sub_dir(format!(
            "dir-space-scanner/{}-{}",
            name,
            Utils::rand_str(6)
        )));
        let rocks = RocksInodeStore::new(conf, true)?;
        InodeStore::new(rocks, Arc::new(TtlBucketList::new(60_000)?))
    }

    fn write_batch(
        store: &InodeStore,
        inodes: &[InodeView],
        edges: &[(i64, String, i64)],
    ) -> CommonResult<()> {
        let mut batch = store.new_batch();
        for inode in inodes {
            batch.write_inode(inode)?;
        }
        for (parent, name, child) in edges {
            batch.add_child(*parent, name, *child)?;
        }
        batch.commit()
    }

    fn dir(name: &str, id: i64, parent: i64) -> InodeView {
        InodeView::new_dir(name.to_string(), InodeDir::new(id, parent))
    }

    fn file(name: &str, id: i64, parent: i64, len: i64) -> InodeView {
        let mut f = InodeFile::new(id, parent);
        f.len = len;
        InodeView::new_file(name.to_string(), f)
    }

    /// root ── a(dir 2001) ── a.txt(file 3001, len 100)
    ///     └── b(dir 2002) ── b.txt(file 3002, len 40), hard link "hard"
    fn seed_basic(store: &InodeStore) -> CommonResult<()> {
        let root = FsDir::create_root();
        let dir_a = dir("a", 2001, ROOT_INODE_ID);
        let dir_b = dir("b", 2002, ROOT_INODE_ID);
        let file_a = file("a.txt", 3001, 2001, 100);
        let file_b = file("b.txt", 3002, 2002, 40);

        write_batch(
            store,
            &[root, dir_a, dir_b, file_a, file_b],
            &[
                (ROOT_INODE_ID, "a".to_string(), 2001),
                (ROOT_INODE_ID, "b".to_string(), 2002),
                (2001, "a.txt".to_string(), 3001),
                (2002, "b.txt".to_string(), 3002),
                // Hard link: second edge to the same file inode 3002.
                (2002, "hard".to_string(), 3002),
            ],
        )
    }

    fn run_global(store: &InodeStore, ctx: &ScanContext) -> CommonResult<UnpublishedSnapshot> {
        let lease = store.begin_snapshot_scan()?;
        GlobalScanner::scan(&lease, ctx)
    }

    fn agg_of(snap: &UnpublishedSnapshot, id: i64) -> DirAgg {
        if id == ROOT_INODE_ID || id == snap.root_id {
            snap.root
        } else {
            *snap
                .entries
                .get(&id)
                .unwrap_or_else(|| panic!("entry {} missing", id))
        }
    }

    // -------------------------------------------------------------------
    // Step 1: real temp-RocksDB global scan
    // -------------------------------------------------------------------

    #[test]
    fn global_scan_basic_tree_counts_and_aggregates() -> CommonResult<()> {
        let store = new_store("basic-tree")?;
        seed_basic(&store)?;
        let active = Arc::new(AtomicBool::new(true));
        let snap = run_global(&store, &context(&active))?;

        // Root: 3 file edges (a.txt, b.txt, hard link), 100 + 40 + 40 bytes,
        // 3 directories (root itself, a, b).
        let root = agg_of(&snap, ROOT_INODE_ID);
        assert_eq!(root.file_count, 3);
        assert_eq!(root.logical_bytes, 180);
        assert_eq!(root.directory_count, 3);

        let dir_a = agg_of(&snap, 2001);
        assert_eq!(dir_a.file_count, 1);
        assert_eq!(dir_a.logical_bytes, 100);
        assert_eq!(dir_a.directory_count, 1);

        let dir_b = agg_of(&snap, 2002);
        assert_eq!(dir_b.file_count, 2); // b.txt + hard link edge
        assert_eq!(dir_b.logical_bytes, 80);
        assert_eq!(dir_b.directory_count, 1);

        assert_eq!(snap.inode_count, 5);
        assert_eq!(snap.edge_count, 5);
        assert_eq!(snap.source, SnapshotSource::Global);
        assert!(!snap.stats.degraded);
        assert_eq!(snap.stats.anomaly_count, 0);
        assert!(snap.finished_ms >= snap.started_ms);

        Ok(())
    }

    #[test]
    fn global_scan_symlink_counts_as_file_entry() -> CommonResult<()> {
        let store = new_store("symlink")?;
        let root = FsDir::create_root();
        let link = InodeView::new_file(
            "lnk".to_string(),
            InodeFile::with_link(4001, 0, "/a", 0o777, None, None),
        );
        write_batch(
            &store,
            &[root, link],
            &[(ROOT_INODE_ID, "lnk".to_string(), 4001)],
        )?;

        let active = Arc::new(AtomicBool::new(true));
        let snap = run_global(&store, &context(&active))?;
        let root_agg = agg_of(&snap, ROOT_INODE_ID);
        assert_eq!(root_agg.file_count, 1);
        assert_eq!(root_agg.logical_bytes, 0);
        assert_eq!(root_agg.directory_count, 1);
        Ok(())
    }

    #[test]
    fn deep_chain_within_depth_limit_aggregates_to_root() -> CommonResult<()> {
        let store = new_store("deep-chain")?;
        let depth = 100;
        let mut inodes = vec![FsDir::create_root()];
        let mut edges = Vec::new();
        let mut parent = ROOT_INODE_ID;
        for i in 0..depth {
            let id = 7000 + i;
            inodes.push(dir(&format!("d{}", i), id, parent));
            edges.push((parent, format!("d{}", i), id));
            parent = id;
        }
        inodes.push(file("leaf", 8000, parent, 5));
        edges.push((parent, "leaf".to_string(), 8000));
        write_batch(&store, &inodes, &edges)?;

        let active = Arc::new(AtomicBool::new(true));
        let snap = run_global(&store, &context(&active))?;
        assert_eq!(snap.root.file_count, 1);
        assert_eq!(snap.root.logical_bytes, 5);
        assert_eq!(snap.root.directory_count, (depth + 1) as u64);
        Ok(())
    }

    // -------------------------------------------------------------------
    // Step 2: error paths
    // -------------------------------------------------------------------

    #[test]
    fn missing_child_inode_is_degraded_anomaly() -> CommonResult<()> {
        let store = new_store("missing-child")?;
        let root = FsDir::create_root();
        // Edge to an inode that does not exist.
        write_batch(
            &store,
            &[root],
            &[(ROOT_INODE_ID, "ghost".to_string(), 9999)],
        )?;

        let active = Arc::new(AtomicBool::new(true));
        let snap = run_global(&store, &context(&active))?;
        assert!(snap.stats.degraded);
        assert_eq!(snap.stats.anomaly_count, 1);
        assert_eq!(snap.root.file_count, 0);
        Ok(())
    }

    #[test]
    fn negative_length_counts_as_zero_and_degrades() -> CommonResult<()> {
        let store = new_store("negative-length")?;
        let root = FsDir::create_root();
        let bad = file("neg", 5001, ROOT_INODE_ID, -7);
        write_batch(
            &store,
            &[root, bad],
            &[(ROOT_INODE_ID, "neg".to_string(), 5001)],
        )?;

        let active = Arc::new(AtomicBool::new(true));
        let snap = run_global(&store, &context(&active))?;
        assert!(snap.stats.degraded);
        assert_eq!(snap.stats.anomaly_count, 1);
        assert_eq!(snap.root.file_count, 1);
        assert_eq!(snap.root.logical_bytes, 0);
        Ok(())
    }

    #[test]
    fn corrupt_inode_bytes_fail_the_round() -> CommonResult<()> {
        let store = new_store("corrupt-inode")?;
        let root = FsDir::create_root();
        write_batch(&store, &[root], &[])?;

        // Inject garbage bytes under a valid inode key.
        let mut batch = store.new_batch();
        batch.put_cf_raw(
            RocksInodeStore::CF_INODES,
            RocksUtils::i64_to_bytes(6001),
            vec![0xffu8, 0x00, 0x13, 0x37],
        )?;
        batch.commit()?;

        // The injected record must actually be visible to a full CF scan.
        let visible = store.store().inodes_iter()?.count();
        assert!(
            visible >= 2,
            "injected record not visible, count={}",
            visible
        );

        let active = Arc::new(AtomicBool::new(true));
        let err = run_global(&store, &context(&active)).unwrap_err();
        let msg = err.to_string();
        // Codec decoding of the garbage record fails the whole round. The
        // injected bytes carry a bad header, so the codec reports "bad magic".
        assert!(msg.contains("bad magic"), "unexpected error: {}", msg);
        Ok(())
    }

    #[test]
    fn unparseable_inode_key_fails_the_round() -> CommonResult<()> {
        let store = new_store("bad-inode-key")?;
        let root = FsDir::create_root();
        write_batch(&store, &[root], &[])?;

        let good: InodeView = file("x", 6002, ROOT_INODE_ID, 1);
        let bytes = MetadataCodec::encode(&good)?;
        // Key is 5 bytes: not a valid inode id key.
        let mut batch = store.new_batch();
        batch.put_cf_raw(RocksInodeStore::CF_INODES, b"short", bytes)?;
        batch.commit()?;

        let active = Arc::new(AtomicBool::new(true));
        let err = run_global(&store, &context(&active)).unwrap_err();
        assert!(err.to_string().contains("inode key"));
        Ok(())
    }

    #[test]
    fn inode_key_value_id_mismatch_fails_the_round() -> CommonResult<()> {
        let store = new_store("id-mismatch")?;
        let root = FsDir::create_root();
        write_batch(&store, &[root], &[])?;

        let inode: InodeView = file("x", 6002, ROOT_INODE_ID, 1);
        let bytes = MetadataCodec::encode(&inode)?;
        // Stored under a different id than the inode itself carries.
        let mut batch = store.new_batch();
        batch.put_cf_raw(
            RocksInodeStore::CF_INODES,
            RocksUtils::i64_to_bytes(6003),
            bytes,
        )?;
        batch.commit()?;

        let active = Arc::new(AtomicBool::new(true));
        let err = run_global(&store, &context(&active)).unwrap_err();
        assert!(err.to_string().contains("mismatch"));
        Ok(())
    }

    #[test]
    fn unparseable_edge_key_fails_the_round() -> CommonResult<()> {
        let store = new_store("bad-edge-key")?;
        let root = FsDir::create_root();
        write_batch(&store, &[root], &[])?;

        let value = RocksUtils::i64_to_bytes(6002);
        let mut batch = store.new_batch();
        batch.put_cf_raw(RocksInodeStore::CF_EDGES, b"ed", value)?;
        batch.commit()?;

        let active = Arc::new(AtomicBool::new(true));
        let err = run_global(&store, &context(&active)).unwrap_err();
        assert!(err.to_string().contains("edge key"));
        Ok(())
    }

    #[test]
    fn deadline_aborts_without_result() -> CommonResult<()> {
        let store = new_store("deadline")?;
        seed_basic(&store)?;

        let ctx = ScanContext {
            deadline: Instant::now() - Duration::from_millis(1),
            is_active: Box::new(|| true),
            limits: limits(),
        };
        let err = run_global(&store, &ctx).unwrap_err();
        assert!(err.to_string().contains("timed out"));
        Ok(())
    }

    #[test]
    fn max_inodes_limit_aborts() -> CommonResult<()> {
        let store = new_store("max-inodes")?;
        seed_basic(&store)?;

        let ctx = ScanContext {
            deadline: Instant::now() + Duration::from_secs(60),
            is_active: Box::new(|| true),
            limits: ScanLimits {
                max_inodes: 2,
                ..limits()
            },
        };
        let err = run_global(&store, &ctx).unwrap_err();
        assert!(err.to_string().contains("MaxInodes"));
        Ok(())
    }

    #[test]
    fn max_edges_limit_aborts() -> CommonResult<()> {
        let store = new_store("max-edges")?;
        seed_basic(&store)?;

        let ctx = ScanContext {
            deadline: Instant::now() + Duration::from_secs(60),
            is_active: Box::new(|| true),
            limits: ScanLimits {
                max_edges: 2,
                ..limits()
            },
        };
        let err = run_global(&store, &ctx).unwrap_err();
        assert!(err.to_string().contains("MaxEdges"));
        Ok(())
    }

    #[test]
    fn max_dirs_limit_aborts() -> CommonResult<()> {
        let store = new_store("max-dirs")?;
        seed_basic(&store)?;

        let ctx = ScanContext {
            deadline: Instant::now() + Duration::from_secs(60),
            is_active: Box::new(|| true),
            limits: ScanLimits {
                max_dirs: 1,
                ..limits()
            },
        };
        let err = run_global(&store, &ctx).unwrap_err();
        assert!(err.to_string().contains("MaxDirs"));
        Ok(())
    }

    #[test]
    fn max_depth_limit_aborts() -> CommonResult<()> {
        let store = new_store("max-depth")?;
        seed_basic(&store)?;

        let ctx = ScanContext {
            deadline: Instant::now() + Duration::from_secs(60),
            is_active: Box::new(|| true),
            limits: ScanLimits {
                max_depth: 1,
                ..limits()
            },
        };
        let err = run_global(&store, &ctx).unwrap_err();
        assert!(err.to_string().contains("MaxDepth"));
        Ok(())
    }

    #[test]
    fn memory_budget_limit_aborts() -> CommonResult<()> {
        let store = new_store("memory-budget")?;
        seed_basic(&store)?;

        let ctx = ScanContext {
            deadline: Instant::now() + Duration::from_secs(60),
            is_active: Box::new(|| true),
            limits: ScanLimits {
                memory_budget_bytes: 1,
                ..limits()
            },
        };
        let err = run_global(&store, &ctx).unwrap_err();
        assert!(err.to_string().contains("memory budget"));
        Ok(())
    }

    #[test]
    fn role_lost_aborts_without_result() -> CommonResult<()> {
        let store = new_store("role-lost")?;
        seed_basic(&store)?;
        let active = Arc::new(AtomicBool::new(false));
        let err = run_global(&store, &context(&active)).unwrap_err();
        assert!(err.to_string().contains("role"));
        Ok(())
    }

    fn run_point(
        store: &InodeStore,
        root_id: i64,
        ctx: &ScanContext,
    ) -> CommonResult<UnpublishedSnapshot> {
        let lease = store.begin_snapshot_scan()?;
        PointScanner::scan(&lease, root_id, ctx)
    }

    #[test]
    fn tracked_point_scan_excludes_sibling_subtree() -> CommonResult<()> {
        let store = new_store("point-sibling")?;
        seed_basic(&store)?;

        let active = Arc::new(AtomicBool::new(true));
        let snap = run_point(&store, 2001, &context(&active))?;

        assert_eq!(snap.root_id, 2001);
        assert_eq!(snap.source, SnapshotSource::TrackedPoint);
        let root = agg_of(&snap, 2001);
        assert_eq!(root.file_count, 1);
        assert_eq!(root.logical_bytes, 100);
        assert!(!snap.entries.contains_key(&2002));
        assert!(!snap.entries.contains_key(&ROOT_INODE_ID));
        Ok(())
    }

    #[test]
    fn tracked_point_child_batch_boundary() -> CommonResult<()> {
        let store = new_store("point-batch")?;
        let root = FsDir::create_root();
        let dir_a = dir("a", 2001, ROOT_INODE_ID);
        let mut inodes = vec![root, dir_a];
        let mut edges = vec![(ROOT_INODE_ID, "a".to_string(), 2001)];

        for i in 0..1025 {
            let id = 10_000 + i;
            inodes.push(file(&format!("f{i}"), id, 2001, 1));
            edges.push((2001, format!("f{i}"), id));
        }
        write_batch(&store, &inodes, &edges)?;

        let active = Arc::new(AtomicBool::new(true));
        let snap = run_point(&store, 2001, &context(&active))?;
        assert_eq!(snap.root.file_count, 1025);
        Ok(())
    }

    #[test]
    fn tracked_point_max_inodes_limit_aborts() -> CommonResult<()> {
        let store = new_store("point-max-inodes")?;
        let root = FsDir::create_root();
        let dir_a = dir("a", 2001, ROOT_INODE_ID);
        write_batch(
            &store,
            &[
                root,
                dir_a,
                file("f1", 3001, 2001, 1),
                file("f2", 3002, 2001, 1),
            ],
            &[
                (ROOT_INODE_ID, "a".to_string(), 2001),
                (2001, "f1".to_string(), 3001),
                (2001, "f2".to_string(), 3002),
            ],
        )?;
        let ctx = ScanContext {
            deadline: Instant::now() + Duration::from_secs(60),
            is_active: Box::new(|| true),
            limits: ScanLimits {
                max_inodes: 1,
                ..limits()
            },
        };
        let err = run_point(&store, 2001, &ctx).unwrap_err();
        assert!(err.to_string().contains("MaxInodes"));
        assert_eq!(
            err.downcast_ref::<crate::master::space::types::ScanError>()
                .map(|e| e.reason),
            Some(crate::master::space::types::ScanAbortReason::Limit)
        );
        Ok(())
    }

    #[test]
    fn tracked_point_max_depth_limit_aborts() -> CommonResult<()> {
        let store = new_store("point-max-depth")?;
        let depth = 5;
        let mut inodes = vec![FsDir::create_root()];
        let mut edges = Vec::new();
        let mut parent = ROOT_INODE_ID;
        for i in 0..depth {
            let id = 7000 + i;
            inodes.push(dir(&format!("d{i}"), id, parent));
            edges.push((parent, format!("d{i}"), id));
            parent = id;
        }
        write_batch(&store, &inodes, &edges)?;

        let ctx = ScanContext {
            deadline: Instant::now() + Duration::from_secs(60),
            is_active: Box::new(|| true),
            limits: ScanLimits {
                max_depth: 2,
                ..limits()
            },
        };
        let err = run_point(&store, ROOT_INODE_ID, &ctx).unwrap_err();
        assert!(err.to_string().contains("MaxDepth"));
        Ok(())
    }

    #[test]
    fn lease_cancelled_aborts_without_result() -> CommonResult<()> {
        let store = new_store("lease-cancel")?;
        seed_basic(&store)?;

        // Acquire the lease, then start a restore on the same control: the
        // epoch bump cancels the lease (restore itself times out on the
        // still-held lease and rolls back without touching the DB).
        let lease = store.begin_snapshot_scan()?;
        store
            .scan_control()
            .begin_restore(Duration::from_millis(1))
            .ok();
        assert!(lease.is_cancelled());

        let active = Arc::new(AtomicBool::new(true));
        let ctx = context(&active);
        let err = GlobalScanner::scan(&lease, &ctx).unwrap_err();
        assert!(err.to_string().contains("cancel"));
        Ok(())
    }

    #[test]
    fn restore_guard_is_exclusive_and_releases_on_drop() -> CommonResult<()> {
        let store = new_store("restore-guard")?;
        let guard = store.begin_restore(Duration::from_secs(1))?;
        assert!(store.begin_restore(Duration::from_millis(1)).is_err());
        drop(guard);
        drop(store.begin_snapshot_scan()?);
        Ok(())
    }

    mod batch;
    mod scale;
}
