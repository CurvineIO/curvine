// Copyright 2026 OPPO.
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

use curvine_config::JournalConf;
use curvine_runtime::common::LocalTime;

/// Follower-side local snapshot trigger for the openraft journal.
///
/// Mirrors the raft-rs follower rule in journal ops instead of raft log
/// entries: a request fires once the applied op-id has advanced more than
/// `snapshot_entries` past the last snapshot, and `snapshot_min_interval`
/// freezes requests after each one. There is no wall-clock trigger; a follower
/// reports the snapshot to the leader. A leader uses its writer-initiated
/// SnapshotEntry when `leader_create_snapshot` is enabled (the default on
/// openraft).
pub(crate) struct SnapshotPolicy {
    snapshot_entries: u64,
    min_interval_ms: u64,
    last_op_id: u64,
    last_ms: u64,
}

impl SnapshotPolicy {
    pub(crate) fn new(conf: &JournalConf) -> Self {
        Self {
            snapshot_entries: conf.snapshot_entries,
            min_interval_ms: conf.snapshot_min_interval.as_millis(),
            last_op_id: 0,
            last_ms: 0,
        }
    }

    /// Record the op-id a created or installed snapshot covers and restart the
    /// freeze window.
    pub(crate) fn anchor(&mut self, op_id: u64) {
        self.last_op_id = op_id;
        self.last_ms = LocalTime::mills();
    }

    /// Whether the applied watermark `applied_op_id` calls for a local
    /// snapshot. A `true` answer anchors `applied_op_id` now, so the next
    /// request needs a fresh op-id delta and an expired freeze window.
    pub(crate) fn should_snapshot(&mut self, applied_op_id: u64) -> bool {
        if self.snapshot_entries == 0 {
            return false;
        }
        let now_ms = LocalTime::mills();
        if now_ms.saturating_sub(self.last_ms) < self.min_interval_ms {
            return false;
        }
        if applied_op_id.saturating_sub(self.last_op_id) <= self.snapshot_entries {
            return false;
        }
        self.anchor(applied_op_id);
        true
    }

    #[cfg(test)]
    pub(crate) fn last_op_id(&self) -> u64 {
        self.last_op_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_runtime::common::DurationUnit;

    fn policy(entries: u64, min_interval_ms: u64) -> SnapshotPolicy {
        SnapshotPolicy::new(&JournalConf {
            snapshot_entries: entries,
            snapshot_min_interval: DurationUnit::new(min_interval_ms),
            ..Default::default()
        })
    }

    #[test]
    fn requests_once_ops_outrun_the_threshold_by_more_than_the_configured_count() {
        let mut p = policy(10, 0);
        assert!(!p.should_snapshot(10));
        assert!(!p.should_snapshot(10));
        assert!(p.should_snapshot(11));
        assert!(!p.should_snapshot(11));
        assert!(!p.should_snapshot(21));
        assert!(p.should_snapshot(22));
    }

    #[test]
    fn freeze_window_blocks_the_next_request() {
        let mut p = policy(10, 600_000);
        assert!(p.should_snapshot(11));
        assert!(!p.should_snapshot(1_000));
        // Backdate the anchor to simulate the freeze window elapsing.
        p.last_ms = p.last_ms.saturating_sub(600_000);
        assert!(p.should_snapshot(1_000));
    }

    #[test]
    fn zero_entries_disables_snapshots() {
        let mut p = policy(0, 0);
        assert!(!p.should_snapshot(u64::MAX));
    }

    #[test]
    fn first_snapshot_is_not_frozen_by_the_interval() {
        let mut p = policy(10, 600_000);
        assert!(!p.should_snapshot(5));
        assert!(p.should_snapshot(11));
    }

    #[test]
    fn anchor_moves_the_count_baseline() {
        let mut p = policy(10, 0);
        p.anchor(100);
        assert!(!p.should_snapshot(110));
        assert!(p.should_snapshot(111));
    }
}
