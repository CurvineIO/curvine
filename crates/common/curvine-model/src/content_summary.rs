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

//! Shared dir-space content summary model.
//!
//! Used by the master RPC handler, the client facades and the CLI so the
//! `curvine fs du` / `curvine fs count` commands no longer define private
//! duplicates. Snapshot metadata is only present for directory results that
//! were served from a published dir-space generation; file results and the
//! CLI live-recursive fallback carry `snapshot = None`.

/// Where a content summary result comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContentSummarySource {
    /// Full-namespace snapshot built by the global scanner.
    Global,
    /// Snapshot built for one tracked point (mount or configured path).
    TrackedPoint,
    /// The path is a file: logical counts come from the live inode.
    LiveFile,
    /// The CLI fell back to a live recursive traversal.
    LiveRecursive,
    /// A source string this version does not understand.
    Unknown(String),
}

impl ContentSummarySource {
    pub fn as_str(&self) -> &'static str {
        match self {
            ContentSummarySource::Global => "GLOBAL",
            ContentSummarySource::TrackedPoint => "TRACKED_POINT",
            ContentSummarySource::LiveFile => "LIVE_FILE",
            ContentSummarySource::LiveRecursive => "LIVE_RECURSIVE",
            ContentSummarySource::Unknown(_) => "UNKNOWN",
        }
    }

    /// Unknown strings from newer peers map to `Unknown` instead of failing.
    pub fn from_str_lossy(value: &str) -> Self {
        match value {
            "GLOBAL" => ContentSummarySource::Global,
            "TRACKED_POINT" => ContentSummarySource::TrackedPoint,
            "LIVE_FILE" => ContentSummarySource::LiveFile,
            "LIVE_RECURSIVE" => ContentSummarySource::LiveRecursive,
            other => ContentSummarySource::Unknown(other.to_string()),
        }
    }
}

/// Metadata of the published snapshot generation a summary was served from.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContentSummarySnapshot {
    pub generation: u64,
    pub started_ms: i64,
    pub finished_ms: i64,
    pub anomaly_count: u64,
    pub degraded: bool,
}

/// Content summary of one path, shared by master RPC, client and CLI.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContentSummary {
    pub logical_bytes: u64,
    /// Bytes consumed by every replica of the files under the path: each file
    /// contributes `len * replicas` instead of the directory's own replica
    /// factor, which is what `curvine fs du` reports as `ALL_REPLICAS`.
    pub replicated_bytes: u64,
    /// Unknown for legacy servers and live results.
    pub cache_bytes: Option<u64>,
    pub cache_reserved_bytes: Option<u64>,
    pub cache_releasing_bytes: Option<u64>,
    pub file_count: u64,
    pub directory_count: u64,
    pub source: Option<ContentSummarySource>,
    /// `Some` only when the result was served from a published snapshot.
    pub snapshot: Option<ContentSummarySnapshot>,
}

impl ContentSummary {
    /// Bytes one file consumes with all its replicas.
    pub fn replicated_size(len: u64, replicas: i32) -> u64 {
        len.saturating_mul(replicas.max(0) as u64)
    }

    /// Result for a file path: live inode data, no snapshot metadata.
    pub fn live_file(logical_bytes: u64, replicas: i32) -> Self {
        ContentSummary {
            logical_bytes,
            replicated_bytes: Self::replicated_size(logical_bytes, replicas),
            cache_bytes: None,
            cache_reserved_bytes: None,
            cache_releasing_bytes: None,
            file_count: 1,
            directory_count: 0,
            source: Some(ContentSummarySource::LiveFile),
            snapshot: None,
        }
    }

    /// Result of the CLI live recursive traversal.
    pub fn live_recursive(
        logical_bytes: u64,
        replicated_bytes: u64,
        file_count: u64,
        directory_count: u64,
    ) -> Self {
        ContentSummary {
            logical_bytes,
            replicated_bytes,
            file_count,
            directory_count,
            cache_bytes: None,
            cache_reserved_bytes: None,
            cache_releasing_bytes: None,
            source: Some(ContentSummarySource::LiveRecursive),
            snapshot: None,
        }
    }

    /// Result served from a published dir-space snapshot generation.
    #[allow(clippy::too_many_arguments)]
    pub fn from_snapshot(
        logical_bytes: u64,
        replicated_bytes: u64,
        file_count: u64,
        directory_count: u64,
        source: ContentSummarySource,
        snapshot: ContentSummarySnapshot,
    ) -> Self {
        ContentSummary {
            logical_bytes,
            replicated_bytes,
            file_count,
            directory_count,
            source: Some(source),
            cache_bytes: None,
            cache_reserved_bytes: None,
            cache_releasing_bytes: None,
            snapshot: Some(snapshot),
        }
    }

    pub fn is_degraded(&self) -> bool {
        self.snapshot.as_ref().map(|s| s.degraded).unwrap_or(false)
    }
}
