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

use curvine_error::{FsError, FsResult};
use curvine_runtime::sync::{AtomicBool, AtomicCounter};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

/// Quorum-commit watermark for the journal (#1814).
///
/// Every record the [`JournalWriter`](super::JournalWriter) enqueues gets a
/// queue sequence, and the `SenderTask` publishes the highest sequence of each
/// batch once raft has committed and applied it (a propose reply is only sent
/// after the leader applied the entry). A mutating RPC can then wait for
/// `enqueued <= committed` before it answers, so a success ACK implies a
/// majority commit instead of a local apply plus an in-memory queue entry.
///
/// Sequence assignment and the channel enqueue happen under one mutex in
/// `send_inner`, so assign order == channel order. Batches are formed in
/// channel order and each publishes its max, so a published `committed`
/// sequence implies every lower sequence was already in an earlier-or-same
/// batch — `committed >= target` is therefore a sound proof for the waiter.
///
/// `publish_failed` marks a sequence range whose propose failed: the records
/// up to it were not confirmed committed, so waiters must fail instead of
/// blocking until their timeout.
///
/// A timeout is not a rollback: the record stays queued and a later flush can
/// still commit it, so the guarantee is at-least-once, never at-most-once.
/// Callers must read the error as "the commit was not observed", not as "the
/// mutation did not happen". `Mkdir`, `SetAttr`, `Symlink`, `Link` and
/// `CreateFile` reconcile through the retry cache, while an `AddBlock` retry
/// can leave the unconfirmed allocation behind as an orphan block.
///
/// When `tracking` is off (the testing writer keeps its receiver in-process
/// and no `SenderTask` exists to publish commits), waits return immediately:
/// nothing can be confirmed, and existing unit tests drive the entries
/// through `take_entries` instead.
pub struct CommitTracker {
    tracking: AtomicBool,
    enqueued: AtomicCounter,
    state: Mutex<TrackerState>,
    notified: Condvar,
}

#[derive(Default)]
struct TrackerState {
    committed: u64,
    failed: u64,
}

impl CommitTracker {
    pub fn new(tracking: bool) -> Self {
        Self {
            tracking: AtomicBool::new(tracking),
            enqueued: AtomicCounter::new(0),
            state: Mutex::new(TrackerState::default()),
            notified: Condvar::new(),
        }
    }

    /// Turn tracking on once a raft-rs `SenderTask` owns the writer's receiver
    /// and will publish commits for its records.
    pub fn enable(&self) {
        self.tracking.set(true);
    }

    /// Test-only switch for the disabled testing writer: turn tracking on so
    /// waits observe publishes made by the test. Only reachable through the
    /// `#[doc(hidden)]` `JournalWriter::set_commit_tracking_for_test`, which
    /// integration tests outside this crate call, so it cannot be cfg(test).
    pub fn enable_for_test(&self) {
        self.enable();
    }

    /// Next queue sequence, assigned to a record that is about to enter the
    /// journal channel.
    pub fn next_seq(&self) -> u64 {
        self.enqueued.add_and_get(1)
    }

    /// Highest assigned sequence: everything a mutating RPC enqueued so far is
    /// covered by waiting for this value.
    pub fn enqueued_seq(&self) -> u64 {
        self.enqueued.get()
    }

    /// Records up to `seq` were committed and applied by the raft majority.
    pub fn publish_committed(&self, seq: u64) {
        if !self.tracking.get() {
            return;
        }
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        if seq > state.committed {
            state.committed = seq;
        }
        drop(state);
        self.notified.notify_all();
    }

    /// The propose carrying records up to `seq` failed: they were not
    /// confirmed committed, so waiters must not block on them.
    pub fn publish_failed(&self, seq: u64) {
        if !self.tracking.get() {
            return;
        }
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        if seq > state.failed {
            state.failed = seq;
        }
        drop(state);
        self.notified.notify_all();
    }

    /// Wait until every record up to `target` is confirmed committed. Fails
    /// with `NotLeaderMaster` when the carrying propose failed or
    /// `timeout_ms` elapsed without a confirmation; `timeout_ms == 0` and a
    /// tracker without tracking are instant passes.
    pub fn wait_committed(&self, target: u64, timeout_ms: u64) -> FsResult<()> {
        if !self.tracking.get() || timeout_ms == 0 || self.committed() >= target {
            return Ok(());
        }

        let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms);
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };

        loop {
            if state.committed >= target {
                return Ok(());
            }
            if state.failed >= target {
                return Err(Self::uncommitted_error(
                    timeout_ms,
                    state.committed,
                    target,
                    "the journal batch carrying it failed to commit",
                ));
            }

            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(Self::uncommitted_error(
                    timeout_ms,
                    state.committed,
                    target,
                    "the raft quorum did not confirm the commit in time",
                ));
            }

            let (guard, _) = self
                .notified
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = guard;
        }
    }

    fn committed(&self) -> u64 {
        match self.state.lock() {
            Ok(state) => state.committed,
            Err(poisoned) => poisoned.into_inner().committed,
        }
    }

    fn uncommitted_error(timeout_ms: u64, committed: u64, target: u64, reason: &str) -> FsError {
        FsError::not_leader(format!(
            "journal commit not confirmed within {} ms (committed {}, enqueued {}): {}; \
            the write is not confirmed committed and may still take effect, retry the request",
            timeout_ms, committed, target, reason
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_error::ErrorKind;
    use std::time::Instant;

    const MS: u64 = 60_000;
    /// Budget for waits that are *expected to fail*: short, so a negative
    /// assertion does not park for a minute before proving itself.
    const NEG_MS: u64 = 40;

    #[test]
    fn wait_passes_once_committed_reaches_the_target() {
        let tracker = CommitTracker::new(true);
        tracker.next_seq();
        tracker.next_seq();

        let err = tracker.wait_committed(2, NEG_MS).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::NotLeaderMaster));

        tracker.publish_committed(1);
        let err = tracker.wait_committed(2, NEG_MS).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::NotLeaderMaster));

        // Released by a publish, so the long budget only guards against a
        // lost wakeup.
        tracker.publish_committed(2);
        tracker.wait_committed(2, MS).unwrap();
        tracker.wait_committed(1, MS).unwrap();
    }

    #[test]
    fn wait_fails_fast_when_the_carrying_propose_failed() {
        let tracker = CommitTracker::new(true);
        tracker.next_seq();
        tracker.next_seq();

        // A failure below the target does not release the waiter.
        tracker.publish_failed(1);
        assert!(tracker.wait_committed(2, NEG_MS).is_err());

        // A failure covering the target releases it immediately, even when a
        // commit without the waiter's records already landed.
        tracker.publish_committed(0);
        tracker.publish_failed(3);
        let err = tracker.wait_committed(2, MS).unwrap_err();
        assert!(err.to_string().contains("failed to commit"));
    }

    #[test]
    fn wait_times_out_without_a_confirmation() {
        let tracker = CommitTracker::new(true);
        tracker.next_seq();

        let start = Instant::now();
        let err = tracker.wait_committed(1, 40).unwrap_err();
        assert!(start.elapsed() >= Duration::from_millis(35));
        assert!(matches!(err.kind(), ErrorKind::NotLeaderMaster));
        assert!(err.to_string().contains("40 ms"));
        // The error must state the at-least-once contract: a timeout means the
        // commit was not observed, not that the write is dropped.
        assert!(err.to_string().contains("may still take effect"));
    }

    #[test]
    fn zero_timeout_and_disabled_tracking_are_instant_passes() {
        let tracker = CommitTracker::new(true);
        tracker.next_seq();
        tracker.wait_committed(1, 0).unwrap();

        let disabled = CommitTracker::new(false);
        disabled.next_seq();
        disabled.wait_committed(1, MS).unwrap();
    }

    #[test]
    fn a_concurrent_waiter_is_released_by_the_publish() {
        let tracker = std::sync::Arc::new(CommitTracker::new(true));
        tracker.next_seq();
        let waiter = {
            let tracker = tracker.clone();
            // A short budget: the publish must release the waiter, and a
            // broken wakeup has to fail the test instead of parking for the
            // full minute.
            std::thread::spawn(move || tracker.wait_committed(1, 2_000))
        };

        // The waiter parks first; the publish must wake it before the timeout.
        std::thread::sleep(Duration::from_millis(50));
        tracker.publish_committed(1);

        waiter
            .join()
            .expect("waiter thread should not panic")
            .expect("the waiter should be released by the commit");
    }

    #[test]
    fn an_uncommitted_older_record_does_not_release_a_newer_waiter() {
        let tracker = CommitTracker::new(true);
        for _ in 0..3 {
            tracker.next_seq();
        }
        tracker.publish_committed(2);

        let err = tracker.wait_committed(3, 40).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::NotLeaderMaster));
        tracker.wait_committed(2, MS).unwrap();
    }
}
