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
