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

use curvine_core_error::{err_box, CommonError, CommonResult};
use std::collections::HashMap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DirAgg {
    pub logical_bytes: u64,
    /// Resident block replica bytes of unshared, UFS-backed files.
    pub cache_bytes: u64,
    /// Bytes consumed by every replica of the files below this directory.
    pub replicated_bytes: u64,
    pub file_count: u64,
    pub directory_count: u64,
}

impl DirAgg {
    pub fn empty_dir() -> Self {
        Self {
            directory_count: 1,
            ..Self::default()
        }
    }

    /// Add one file edge: its logical length and its replicated size.
    pub fn add_file(&mut self, len: i64, replicas: u8) -> CommonResult<()> {
        let len = len.max(0) as u64;
        add(&mut self.logical_bytes, len, "logical_bytes")?;
        let Some(size) = len.checked_mul(u64::from(replicas)) else {
            return err_box!("dir-space replicated_bytes overflow");
        };
        add(&mut self.replicated_bytes, size, "replicated_bytes")?;
        add(&mut self.file_count, 1, "file_count")
    }

    pub fn add_cache_bytes(&mut self, bytes: u64) -> CommonResult<()> {
        add(&mut self.cache_bytes, bytes, "cache_bytes")
    }

    pub fn merge(&mut self, other: &DirAgg) -> CommonResult<()> {
        add(
            &mut self.logical_bytes,
            other.logical_bytes,
            "logical_bytes",
        )?;
        self.add_cache_bytes(other.cache_bytes)?;
        add(
            &mut self.replicated_bytes,
            other.replicated_bytes,
            "replicated_bytes",
        )?;
        add(&mut self.file_count, other.file_count, "file_count")?;
        add(
            &mut self.directory_count,
            other.directory_count,
            "directory_count",
        )
    }
}

#[inline]
fn add(total: &mut u64, value: u64, field: &str) -> CommonResult<()> {
    let Some(sum) = total.checked_add(value) else {
        return err_box!("dir-space {} overflow", field);
    };
    *total = sum;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AggregationStats {
    pub anomaly_count: u64,
    pub degraded: bool,
}

impl AggregationStats {
    pub fn record_anomaly(&mut self, count: u64) {
        self.anomaly_count = self.anomaly_count.saturating_add(count);
        self.degraded = true;
    }
}

/// Structured abort reason carried by [`ScanError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanAbortReason {
    Cancelled,
    RoleLost,
    Timeout,
    Limit,
    Failed,
}

/// Scanner error with a machine-classifiable abort reason.
#[derive(Debug)]
pub struct ScanError {
    pub reason: ScanAbortReason,
    pub message: String,
}

impl fmt::Display for ScanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ScanError {}

pub(crate) fn scan_error(reason: ScanAbortReason, message: impl Into<String>) -> CommonError {
    Box::new(ScanError {
        reason,
        message: message.into(),
    })
}

/// Where a served content-summary result came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotSource {
    /// Full-namespace snapshot built by the global scanner.
    Global,
    /// Snapshot rooted at a tracked point (mount or configured path).
    TrackedPoint,
}

impl SnapshotSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            SnapshotSource::Global => "GLOBAL",
            SnapshotSource::TrackedPoint => "TRACKED_POINT",
        }
    }
}

/// Metadata of one published immutable generation.
///
/// `generation` is assigned by the snapshot store inside the publish critical
/// section; scanner products carry a placeholder until they are published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotMeta {
    pub generation: u64,
    pub started_ms: i64,
    pub finished_ms: i64,
    pub inode_count: u64,
    pub edge_count: u64,
    pub anomaly_count: u64,
    pub degraded: bool,
}

/// An immutable, fully built dir-space generation for one subtree.
///
/// `entries` maps every directory inode id in the subtree (excluding
/// `root_id`) to its recursive aggregate; the root's own aggregate is carried
/// by the scanner output and merged into the snapshot by the publisher.
#[derive(Debug, Clone)]
pub struct DirSpaceSnapshot {
    pub meta: SnapshotMeta,
    /// Serving term that owns this snapshot; consumers reject stale terms.
    pub(crate) term: u64,
    /// Configuration epoch when the scan started.
    pub(crate) config_epoch: u64,
    pub(crate) started: std::time::Instant,
    pub root_id: i64,
    pub source: SnapshotSource,
    pub entries: HashMap<i64, DirAgg>,
    /// Sparse directory quota table. Missing entries have no quota.
    pub quotas: HashMap<i64, u64>,
}
