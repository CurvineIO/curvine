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

//! Watching for a second live controller. Exactly one may serve a cluster:
//! two would each hand out the whole budget.

use super::{ConcurrencyController, State};
use std::time::{Duration, Instant};

impl ConcurrencyController {
    /// Evidence, from outside the worker reports, that another controller is
    /// alive (for example a job lease renewed by a different owner).
    pub fn report_foreign_controller(&self, now: Instant) {
        self.state.lock().note_conflict(now);
    }
}

impl State {
    pub(super) fn conflict_window(&self) -> Duration {
        self.conf.quota_ttl * 2
    }

    pub(super) fn note_conflict(&mut self, now: Instant) {
        if self.conflict_first.is_none() {
            self.conflict_first = Some(now);
        }
        self.conflict_last = Some(now);
    }

    /// A rolling restart briefly shows two controllers; only evidence that
    /// persists counts.
    pub(super) fn conflict_active(&self, now: Instant) -> bool {
        self.conflict_first
            .is_some_and(|first| now.saturating_duration_since(first) > self.conflict_window())
    }
}
