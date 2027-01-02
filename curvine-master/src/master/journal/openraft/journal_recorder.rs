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

use crate::master::journal::UfsLoader;
use crate::master::{MasterMetrics, MasterMonitor};
use curvine_openraft::openraft_core::metrics::MetricsRecorder;
use curvine_runtime::sync::AtomicBool;
use std::fmt::{Debug, Formatter};

/// Publishes the authoritative Raft state to the master monitors as openraft
/// forwards its metrics from the core task.
pub struct JournalRecorder {
    monitor: MasterMonitor,
    ufs_loader: UfsLoader,
    metrics: &'static MasterMetrics,
    was_leader: AtomicBool,
}

impl JournalRecorder {
    pub fn new(
        monitor: MasterMonitor,
        ufs_loader: UfsLoader,
        metrics: &'static MasterMetrics,
    ) -> Self {
        Self {
            monitor,
            ufs_loader,
            metrics,
            was_leader: AtomicBool::new(false),
        }
    }
}

impl Debug for JournalRecorder {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JournalRecorder").finish()
    }
}

impl MetricsRecorder for JournalRecorder {
    fn record_apply_batch(&self, _entry_count: u64) {}

    fn record_append_batch(&self, _entry_count: u64) {}

    fn record_write_batch(&self, _entry_count: u64) {}

    fn set_current_term(&self, term: u64) {
        self.monitor.set_term(term);
        self.metrics.journal_term.set(term as i64);
    }

    fn set_last_log_index(&self, _index: u64) {}

    fn set_committed_index(&self, index: u64) {
        self.metrics.journal_committed.set(index as i64);
    }

    fn set_applied_index(&self, _index: u64) {}

    fn set_snapshot_index(&self, _index: u64) {}

    fn set_purged_index(&self, _index: u64) {}

    fn set_server_state(&self, state: u8) {
        // States: 0=Learner, 1=Follower, 2=Candidate, 3=Leader, 4=Shutdown.
        // openraft forwards this on every metrics update, so the UFS writer
        // role tracks leadership without a separate observer task.
        self.ufs_loader.set_leader(state == 3);

        // Leader-first writes the metadata store before the entry commits, so a
        // former leader's local state can hold writes that never committed, and
        // openraft cannot roll its state machine back. Stop the process on the
        // Leader -> non-leader transition; a restart rebuilds the metadata store
        // from the stored snapshot and committed log.
        if state == 3 {
            self.was_leader.set(true);
        } else if state == 4 {
            self.was_leader.set(false);
        } else if self.was_leader.compare_and_set(true, false) {
            log::error!(
                "openraft journal lost leadership (state={}); aborting master so a restart \
                 rebuilds the metadata store from committed state",
                state
            );
            std::process::abort();
        }

        match state {
            1 => {
                self.monitor.advance_follower();
            }

            3 => {
                self.monitor.advance_leader();
            }

            4 => {
                self.monitor.advance_exit();
            }

            _ => {
                if self.monitor.is_active() {
                    self.monitor.advance_follower();
                }
            }
        }
    }

    fn increment_vote(&self) {}

    fn increment_heartbeat(&self) {}

    fn increment_append(&self) {}
}
