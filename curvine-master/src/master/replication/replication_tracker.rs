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

use super::master_replication_manager::{BlockId, ReplicationReason};
use curvine_model::WorkerAddress;
use curvine_proto::ReportBlockReplicationRequest;
use curvine_runtime::sync::{FastDashMap, FastMutex};
use dashmap::mapref::entry::Entry;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::OwnedSemaphorePermit;

pub(super) type WorkerId = u32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReportProtocol {
    AwaitingAck,
    AttemptAware,
    Legacy,
}

#[derive(Clone, Debug)]
pub(super) struct ReplicationAttempt {
    pub(super) attempt_id: String,
    pub(super) source_worker_id: WorkerId,
    pub(super) source_worker_session_id: String,
    pub(super) target_worker: WorkerAddress,
    pub(super) target_worker_session_id: String,
    pub(super) reason: ReplicationReason,
    report_protocol: ReportProtocol,
    pending_legacy_report: Option<ReportBlockReplicationRequest>,
}

impl ReplicationAttempt {
    pub(super) fn new(
        attempt_id: String,
        source_worker_id: WorkerId,
        source_worker_session_id: String,
        target_worker: WorkerAddress,
        target_worker_session_id: String,
    ) -> Self {
        Self {
            attempt_id,
            source_worker_id,
            source_worker_session_id,
            target_worker,
            target_worker_session_id,
            reason: ReplicationReason::Repair,
            report_protocol: ReportProtocol::AwaitingAck,
            pending_legacy_report: None,
        }
    }

    pub(super) fn fence_epoch(&self) -> Option<(u64, u64)> {
        self.reason.fence_epoch()
    }
}

pub(super) struct InflightReplicationJob {
    pub(super) attempt: ReplicationAttempt,
    pub(super) deadline_ms: u64,
    _permit: OwnedSemaphorePermit,
}

#[derive(Clone, Debug)]
pub(super) struct UncertainReplicationJob {
    pub(super) attempt: ReplicationAttempt,
    reconciliation_id: u64,
}

pub(super) struct CompletingReplicationJob {
    pub(super) attempt: ReplicationAttempt,
}

pub(super) enum ReplicationState {
    Queued(ReplicationReason),
    Inflight(InflightReplicationJob),
    Uncertain(UncertainReplicationJob),
    Completing(CompletingReplicationJob),
    Quarantined { until_ms: u64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TrackedStateKind {
    Inflight,
    Uncertain,
}

#[derive(Clone, Debug)]
pub(super) struct AttemptSnapshot {
    pub(super) attempt: ReplicationAttempt,
    pub(super) kind: TrackedStateKind,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct UncertainReconciliation {
    pub(super) next_check_ms: u64,
    pub(super) block_id: BlockId,
    pub(super) attempt_id: String,
    pub(super) since_ms: u64,
    pub(super) retry_count: u32,
    reconciliation_id: u64,
}

#[derive(Clone, Debug)]
pub(super) struct InflightSnapshot {
    pub(super) block_id: BlockId,
    pub(super) attempt_id: String,
    pub(super) deadline_ms: u64,
    pub(super) source_worker_id: WorkerId,
    pub(super) source_worker_session_id: String,
    pub(super) target_worker_id: WorkerId,
    pub(super) target_worker_session_id: String,
}

pub(super) struct AcceptedReport {
    pub(super) request: ReportBlockReplicationRequest,
    pub(super) snapshot: AttemptSnapshot,
    pub(super) previous_state: ReplicationState,
}

pub(super) enum ReportDisposition {
    Process(Box<AcceptedReport>),
    Deferred,
    Ignore,
}

pub(super) enum AckDisposition {
    Accepted(Option<ReportBlockReplicationRequest>),
    Mismatch,
    Inactive,
}

pub(super) struct ReplicationTracker {
    active: FastDashMap<BlockId, ReplicationState>,
    uncertain_reconciliation: FastMutex<BinaryHeap<Reverse<UncertainReconciliation>>>,
    next_reconciliation_id: AtomicU64,
    // Legacy reports have no attempt ID, so a delayed duplicate cannot be distinguished from a
    // later attempt for the same block. Keep the quarantine in the same map as active attempts so
    // completion and quarantine publication are one atomic state transition.
    legacy_quarantine_ms: u64,
}

impl ReplicationTracker {
    pub(super) fn new(legacy_quarantine_ms: u64) -> Self {
        Self {
            active: Default::default(),
            uncertain_reconciliation: FastMutex::new(BinaryHeap::new()),
            next_reconciliation_id: AtomicU64::new(1),
            legacy_quarantine_ms,
        }
    }

    #[cfg(test)]
    fn queue(&self, block_id: BlockId, now_ms: u64) -> bool {
        self.queue_for(block_id, now_ms, ReplicationReason::Repair)
    }

    pub(super) fn queue_for(
        &self,
        block_id: BlockId,
        now_ms: u64,
        reason: ReplicationReason,
    ) -> bool {
        match self.active.entry(block_id) {
            Entry::Vacant(entry) => {
                entry.insert(ReplicationState::Queued(reason));
                true
            }
            Entry::Occupied(mut entry) => match entry.get() {
                ReplicationState::Quarantined { until_ms } if now_ms >= *until_ms => {
                    entry.insert(ReplicationState::Queued(reason));
                    true
                }
                _ => false,
            },
        }
    }

    pub(super) fn has_drain(
        &self,
        block_id: BlockId,
        request: &super::master_replication_manager::DrainRequest,
    ) -> bool {
        self.active.get(&block_id).is_some_and(|state| {
            let reason = match state.value() {
                ReplicationState::Queued(reason) => reason,
                ReplicationState::Inflight(job) => &job.attempt.reason,
                ReplicationState::Uncertain(job) => &job.attempt.reason,
                ReplicationState::Completing(job) => &job.attempt.reason,
                ReplicationState::Quarantined { .. } => return false,
            };
            reason.drain() == Some(request)
        })
    }

    pub(super) fn cancel_queued(&self, block_id: BlockId) -> bool {
        self.active
            .remove_if(&block_id, |_, state| {
                matches!(state, ReplicationState::Queued(_))
            })
            .is_some()
    }

    pub(super) fn promote(
        &self,
        block_id: BlockId,
        attempt: ReplicationAttempt,
        deadline_ms: u64,
        permit: OwnedSemaphorePermit,
    ) -> bool {
        match self.active.entry(block_id) {
            Entry::Occupied(mut entry) if matches!(entry.get(), ReplicationState::Queued(reason) if reason == &attempt.reason) =>
            {
                entry.insert(ReplicationState::Inflight(InflightReplicationJob {
                    attempt,
                    deadline_ms,
                    _permit: permit,
                }));
                true
            }
            _ => false,
        }
    }

    pub(super) fn is_inflight(&self, block_id: BlockId, attempt_id: &str) -> bool {
        self.active.get(&block_id).is_some_and(|state| {
            matches!(state.value(), ReplicationState::Inflight(job) if job.attempt.attempt_id == attempt_id)
        })
    }

    pub(super) fn acknowledge(
        &self,
        block_id: BlockId,
        attempt_id: &str,
        response_attempt_id: Option<&str>,
    ) -> AckDisposition {
        let Some(mut state) = self.active.get_mut(&block_id) else {
            return AckDisposition::Inactive;
        };
        let attempt = match state.value_mut() {
            ReplicationState::Inflight(job) if job.attempt.attempt_id == attempt_id => {
                &mut job.attempt
            }
            ReplicationState::Uncertain(job) if job.attempt.attempt_id == attempt_id => {
                &mut job.attempt
            }
            _ => return AckDisposition::Inactive,
        };

        match response_attempt_id {
            Some(response_id) if response_id == attempt_id => {
                attempt.report_protocol = ReportProtocol::AttemptAware;
                // A modern worker always reports the attempt ID. Any early report without one is
                // stale or malformed and must not complete this attempt.
                attempt.pending_legacy_report = None;
                AckDisposition::Accepted(None)
            }
            Some(_) => AckDisposition::Mismatch,
            None if attempt.reason.is_move() => AckDisposition::Mismatch,
            None => {
                attempt.report_protocol = ReportProtocol::Legacy;
                AckDisposition::Accepted(attempt.pending_legacy_report.take())
            }
        }
    }

    pub(super) fn accept_report(
        &self,
        request: ReportBlockReplicationRequest,
    ) -> ReportDisposition {
        let block_id = request.block_id;
        let Entry::Occupied(mut entry) = self.active.entry(block_id) else {
            return ReportDisposition::Ignore;
        };

        let (attempt, kind) = match entry.get_mut() {
            ReplicationState::Inflight(job) => (&mut job.attempt, TrackedStateKind::Inflight),
            ReplicationState::Uncertain(job) => (&mut job.attempt, TrackedStateKind::Uncertain),
            ReplicationState::Queued(_)
            | ReplicationState::Completing(_)
            | ReplicationState::Quarantined { .. } => {
                return ReportDisposition::Ignore;
            }
        };

        if let Some(report_attempt_id) = request.attempt_id.as_deref() {
            if report_attempt_id != attempt.attempt_id {
                return ReportDisposition::Ignore;
            }
            attempt.report_protocol = ReportProtocol::AttemptAware;
            attempt.pending_legacy_report = None;
        } else {
            if attempt.reason.is_move() {
                return ReportDisposition::Ignore;
            }
            match attempt.report_protocol {
                ReportProtocol::AwaitingAck => {
                    // accept_job sends its ACK immediately after queueing, but the worker task may
                    // still win the race and report first. Hold one such report until the ACK tells
                    // us whether this worker understands attempt IDs.
                    attempt.pending_legacy_report = Some(request);
                    return ReportDisposition::Deferred;
                }
                ReportProtocol::AttemptAware => return ReportDisposition::Ignore,
                ReportProtocol::Legacy => {}
            }
        }

        let snapshot = AttemptSnapshot {
            attempt: attempt.clone(),
            kind,
        };
        // Claim completion while holding the shard lock. This prevents duplicate reports and the
        // timeout reaper from both processing the same attempt. The permit is carried in the
        // returned previous state until the caller accounts for the transition.
        let previous_state = entry.insert(ReplicationState::Completing(CompletingReplicationJob {
            attempt: snapshot.attempt.clone(),
        }));
        ReportDisposition::Process(Box::new(AcceptedReport {
            request,
            snapshot,
            previous_state,
        }))
    }

    pub(super) fn finish_completing(
        &self,
        block_id: BlockId,
        attempt_id: &str,
        now_ms: u64,
    ) -> bool {
        let Entry::Occupied(mut entry) = self.active.entry(block_id) else {
            return false;
        };
        let protocol = match entry.get() {
            ReplicationState::Completing(job) if job.attempt.attempt_id == attempt_id => {
                job.attempt.report_protocol
            }
            _ => return false,
        };
        if protocol == ReportProtocol::AttemptAware {
            entry.remove();
        } else {
            entry.insert(ReplicationState::Quarantined {
                until_ms: now_ms.saturating_add(self.legacy_quarantine_ms),
            });
        }
        true
    }

    pub(super) fn uncertain_attempt(
        &self,
        block_id: BlockId,
        attempt_id: &str,
    ) -> Option<ReplicationAttempt> {
        self.active
            .get(&block_id)
            .and_then(|state| match state.value() {
                ReplicationState::Uncertain(job) if job.attempt.attempt_id == attempt_id => {
                    Some(job.attempt.clone())
                }
                _ => None,
            })
    }

    pub(super) fn restore_completing_as_uncertain(
        &self,
        block_id: BlockId,
        attempt_id: &str,
        now_ms: u64,
    ) -> bool {
        let reconciliation_id = self.next_reconciliation_id.fetch_add(1, Ordering::Relaxed);
        let transitioned = match self.active.entry(block_id) {
            Entry::Occupied(mut entry) => {
                let attempt = match entry.get() {
                    ReplicationState::Completing(job) if job.attempt.attempt_id == attempt_id => {
                        job.attempt.clone()
                    }
                    _ => return false,
                };
                entry.insert(ReplicationState::Uncertain(UncertainReplicationJob {
                    attempt,
                    reconciliation_id,
                }));
                true
            }
            Entry::Vacant(_) => false,
        };
        if transitioned {
            self.enqueue_uncertain(block_id, attempt_id, now_ms, reconciliation_id);
        }
        transitioned
    }

    pub(super) fn cancel_known_inactive(
        &self,
        block_id: BlockId,
        attempt_id: &str,
    ) -> Option<ReplicationState> {
        self.active
            .remove_if(&block_id, |_, state| match state {
                ReplicationState::Inflight(job) => job.attempt.attempt_id == attempt_id,
                ReplicationState::Uncertain(job) => job.attempt.attempt_id == attempt_id,
                ReplicationState::Queued(_)
                | ReplicationState::Completing(_)
                | ReplicationState::Quarantined { .. } => false,
            })
            .map(|(_, state)| state)
    }

    pub(super) fn remove_matching(
        &self,
        block_id: BlockId,
        attempt_id: &str,
        now_ms: u64,
    ) -> Option<ReplicationState> {
        let Entry::Occupied(mut entry) = self.active.entry(block_id) else {
            return None;
        };
        let protocol = match entry.get() {
            ReplicationState::Inflight(job) if job.attempt.attempt_id == attempt_id => {
                job.attempt.report_protocol
            }
            ReplicationState::Uncertain(job) if job.attempt.attempt_id == attempt_id => {
                job.attempt.report_protocol
            }
            _ => return None,
        };
        if protocol == ReportProtocol::AttemptAware {
            Some(entry.remove())
        } else {
            Some(entry.insert(ReplicationState::Quarantined {
                until_ms: now_ms.saturating_add(self.legacy_quarantine_ms),
            }))
        }
    }

    pub(super) fn mark_uncertain(&self, block_id: BlockId, attempt_id: &str, now_ms: u64) -> bool {
        let reconciliation_id = self.next_reconciliation_id.fetch_add(1, Ordering::Relaxed);
        let transitioned = match self.active.entry(block_id) {
            Entry::Occupied(mut entry) => {
                let attempt = match entry.get() {
                    ReplicationState::Inflight(job) if job.attempt.attempt_id == attempt_id => {
                        job.attempt.clone()
                    }
                    _ => return false,
                };
                entry.insert(ReplicationState::Uncertain(UncertainReplicationJob {
                    attempt,
                    reconciliation_id,
                }));
                true
            }
            Entry::Vacant(_) => false,
        };
        if transitioned {
            self.enqueue_uncertain(block_id, attempt_id, now_ms, reconciliation_id);
        }
        transitioned
    }

    fn enqueue_uncertain(
        &self,
        block_id: BlockId,
        attempt_id: &str,
        since_ms: u64,
        reconciliation_id: u64,
    ) {
        self.uncertain_reconciliation
            .lock()
            .push(Reverse(UncertainReconciliation {
                next_check_ms: since_ms,
                block_id,
                attempt_id: attempt_id.to_string(),
                since_ms,
                retry_count: 0,
                reconciliation_id,
            }));
    }

    pub(super) fn take_due_uncertain(
        &self,
        now_ms: u64,
        limit: usize,
    ) -> Vec<UncertainReconciliation> {
        let mut queue = self.uncertain_reconciliation.lock();
        let mut due = Vec::with_capacity(limit.min(queue.len()));
        while due.len() < limit {
            let Some(Reverse(next)) = queue.peek() else {
                break;
            };
            if next.next_check_ms > now_ms {
                break;
            }
            let Reverse(next) = queue.pop().expect("peeked uncertain entry must exist");
            due.push(next);
        }
        due
    }

    pub(super) fn reschedule_uncertain(
        &self,
        mut reconciliation: UncertainReconciliation,
        next_check_ms: u64,
    ) -> bool {
        let is_current = self
            .active
            .get(&reconciliation.block_id)
            .is_some_and(|state| {
                matches!(
                    state.value(),
                    ReplicationState::Uncertain(job)
                        if job.attempt.attempt_id == reconciliation.attempt_id
                            && job.reconciliation_id == reconciliation.reconciliation_id
                )
            });
        if !is_current {
            return false;
        }

        reconciliation.next_check_ms = next_check_ms;
        reconciliation.retry_count = reconciliation.retry_count.saturating_add(1);
        self.uncertain_reconciliation
            .lock()
            .push(Reverse(reconciliation));
        true
    }

    pub(super) fn is_current_uncertain(&self, reconciliation: &UncertainReconciliation) -> bool {
        self.active
            .get(&reconciliation.block_id)
            .is_some_and(|state| {
                matches!(
                    state.value(),
                    ReplicationState::Uncertain(job)
                        if job.attempt.attempt_id == reconciliation.attempt_id
                            && job.reconciliation_id == reconciliation.reconciliation_id
                )
            })
    }

    pub(super) fn inflight_snapshots(&self) -> Vec<InflightSnapshot> {
        self.active
            .iter()
            .filter_map(|entry| match entry.value() {
                ReplicationState::Inflight(job) => Some(InflightSnapshot {
                    block_id: *entry.key(),
                    attempt_id: job.attempt.attempt_id.clone(),
                    deadline_ms: job.deadline_ms,
                    source_worker_id: job.attempt.source_worker_id,
                    source_worker_session_id: job.attempt.source_worker_session_id.clone(),
                    target_worker_id: job.attempt.target_worker.worker_id,
                    target_worker_session_id: job.attempt.target_worker_session_id.clone(),
                }),
                _ => None,
            })
            .collect()
    }

    #[cfg(test)]
    fn uncertain_count(&self) -> usize {
        self.active
            .iter()
            .filter(|entry| matches!(entry.value(), ReplicationState::Uncertain(_)))
            .count()
    }

    #[cfg(test)]
    fn uncertain_queue_len(&self) -> usize {
        self.uncertain_reconciliation.lock().len()
    }

    pub(super) fn prune_expired_quarantine(&self, now_ms: u64) {
        self.active.retain(|_, state| {
            !matches!(state, ReplicationState::Quarantined { until_ms } if now_ms >= *until_ms)
        });
    }

    #[cfg(test)]
    fn active_len(&self) -> usize {
        self.active.len()
    }

    #[cfg(test)]
    fn quarantine_len(&self) -> usize {
        self.active
            .iter()
            .filter(|entry| matches!(entry.value(), ReplicationState::Quarantined { .. }))
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::replication::master_replication_manager::DrainRequest;
    use curvine_proto::StorageTypeProto;
    use std::sync::Arc;
    use tokio::sync::{Barrier, Semaphore};

    fn attempt(id: &str) -> ReplicationAttempt {
        ReplicationAttempt::new(
            id.to_string(),
            1,
            "source-session".to_string(),
            WorkerAddress {
                worker_id: 2,
                ..Default::default()
            },
            "target-session".to_string(),
        )
    }

    fn report(attempt_id: Option<&str>) -> ReportBlockReplicationRequest {
        ReportBlockReplicationRequest {
            block_id: 1,
            storage_type: StorageTypeProto::Disk.into(),
            success: true,
            message: None,
            attempt_id: attempt_id.map(str::to_string),
        }
    }

    #[tokio::test]
    async fn move_ignores_legacy_and_stale_results_and_completes_once() {
        use super::super::master_replication_manager::MoveRequest;

        let tracker = ReplicationTracker::new(100);
        let budget = Arc::new(Semaphore::new(1));
        let mut job = attempt("move-2");
        job.reason = ReplicationReason::Move {
            request: MoveRequest {
                source: job.source_worker_id,
                source_session: job.source_worker_session_id.clone(),
                target: job.target_worker.worker_id,
                target_session: job.target_worker_session_id.clone(),
            },
            epoch: (2, 3),
        };
        assert!(tracker.queue_for(1, 0, job.reason.clone()));
        assert!(tracker.promote(
            1,
            job,
            u64::MAX,
            budget.clone().acquire_owned().await.unwrap()
        ));
        assert!(matches!(
            tracker.acknowledge(1, "move-2", None),
            AckDisposition::Mismatch
        ));
        for stale in [None, Some("move-1")] {
            assert!(matches!(
                tracker.accept_report(report(stale)),
                ReportDisposition::Ignore
            ));
        }
        assert_eq!(budget.available_permits(), 0);
        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("move-2")))
        else {
            panic!("current Move result should claim completion");
        };
        assert_eq!(accepted.snapshot.attempt.fence_epoch(), Some((2, 3)));
        assert!(matches!(
            tracker.accept_report(report(Some("move-2"))),
            ReportDisposition::Ignore
        ));
        drop(accepted);
        assert!(tracker.finish_completing(1, "move-2", 1));
        assert!(matches!(
            tracker.accept_report(report(Some("move-2"))),
            ReportDisposition::Ignore
        ));
        assert_eq!(budget.available_permits(), 1);
    }

    fn drain_request(worker_id: u32, session: &str, epoch: (u64, u64)) -> DrainRequest {
        DrainRequest {
            worker_id,
            session: session.to_string(),
            epoch,
        }
    }

    #[test]
    fn has_drain_matches_only_the_queued_drain_request() {
        let tracker = ReplicationTracker::new(100);
        let request = drain_request(7, "drain-session", (1, 2));
        assert!(tracker.queue_for(
            1,
            0,
            ReplicationReason::Drain(drain_request(7, "drain-session", (1, 2)))
        ));

        assert!(tracker.has_drain(1, &request));
        assert!(!tracker.has_drain(1, &drain_request(7, "drain-session", (1, 3))));
        assert!(!tracker.has_drain(1, &drain_request(8, "drain-session", (1, 2))));
        assert!(!tracker.has_drain(2, &request));

        assert!(tracker.queue_for(2, 0, ReplicationReason::Repair));
        assert!(!tracker.has_drain(2, &request));

        assert!(tracker.cancel_queued(1));
        assert!(!tracker.has_drain(1, &request));
    }

    #[test]
    fn duplicate_enqueue_has_one_active_block() {
        let tracker = ReplicationTracker::new(100);
        assert!(tracker.queue(1, 0));
        assert!(!tracker.queue(1, 0));
        assert_eq!(tracker.active_len(), 1);
    }

    #[tokio::test]
    async fn early_attempt_aware_report_finishes_registered_attempt() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));

        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("attempt-1")))
        else {
            panic!("attempt-aware report must be processed");
        };
        assert_eq!(accepted.snapshot.kind, TrackedStateKind::Inflight);
        assert!(matches!(
            &accepted.previous_state,
            ReplicationState::Inflight(_)
        ));
        drop(accepted);
        assert_eq!(semaphore.available_permits(), 1);
        assert!(tracker.finish_completing(1, "attempt-1", 1));
        assert!(tracker.queue(1, 1));
    }

    #[tokio::test]
    async fn duplicate_reports_claim_completion_once() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));

        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("attempt-1")))
        else {
            panic!("first report must claim completion");
        };
        assert!(matches!(
            tracker.accept_report(report(Some("attempt-1"))),
            ReportDisposition::Ignore
        ));
        drop(accepted);
        assert_eq!(semaphore.available_permits(), 1);
        assert!(tracker.finish_completing(1, "attempt-1", 1));
        assert!(!tracker.finish_completing(1, "attempt-1", 1));
    }

    #[tokio::test]
    async fn metadata_failure_restores_completing_as_uncertain() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));

        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("attempt-1")))
        else {
            panic!("report must claim completion");
        };
        drop(accepted);
        assert_eq!(semaphore.available_permits(), 1);

        assert!(tracker.restore_completing_as_uncertain(1, "attempt-1", 10));
        let due = tracker.take_due_uncertain(10, 10);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].block_id, 1);
        assert_eq!(due[0].attempt_id, "attempt-1");
        assert_eq!(due[0].since_ms, 10);
        assert!(!tracker.queue(1, 10));
    }

    #[tokio::test]
    async fn timeout_cannot_replace_completing_state() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));

        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("attempt-1")))
        else {
            panic!("report must claim completion");
        };
        assert!(!tracker.mark_uncertain(1, "attempt-1", 10));
        assert!(tracker.inflight_snapshots().is_empty());
        assert_eq!(tracker.uncertain_count(), 0);

        drop(accepted);
        assert_eq!(semaphore.available_permits(), 1);
        assert!(tracker.finish_completing(1, "attempt-1", 10));
    }

    #[tokio::test]
    async fn completing_legacy_attempt_is_temporarily_quarantined() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));
        assert!(matches!(
            tracker.acknowledge(1, "attempt-1", None),
            AckDisposition::Accepted(None)
        ));

        let ReportDisposition::Process(accepted) = tracker.accept_report(report(None)) else {
            panic!("legacy report must claim completion after legacy ACK");
        };
        drop(accepted);
        assert!(tracker.finish_completing(1, "attempt-1", 10));
        assert!(!tracker.queue(1, 109));
        assert!(tracker.queue(1, 110));
    }

    #[tokio::test]
    async fn early_legacy_report_waits_for_legacy_ack() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));
        assert!(matches!(
            tracker.accept_report(report(None)),
            ReportDisposition::Deferred
        ));
        let AckDisposition::Accepted(Some(pending)) = tracker.acknowledge(1, "attempt-1", None)
        else {
            panic!("legacy ACK must release the deferred report");
        };
        assert!(matches!(
            tracker.accept_report(pending),
            ReportDisposition::Process(_)
        ));
    }

    #[tokio::test]
    async fn modern_ack_discards_legacy_report() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));
        assert!(matches!(
            tracker.accept_report(report(None)),
            ReportDisposition::Deferred
        ));
        assert!(matches!(
            tracker.acknowledge(1, "attempt-1", Some("attempt-1")),
            AckDisposition::Accepted(None)
        ));
        assert!(matches!(
            tracker.accept_report(report(None)),
            ReportDisposition::Ignore
        ));
    }

    #[tokio::test]
    async fn known_unsent_attempt_can_be_requeued_without_quarantine() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));

        tracker
            .cancel_known_inactive(1, "attempt-1")
            .expect("known-unsent attempt must be removed");
        assert!(tracker.queue(1, 0));
    }

    #[tokio::test]
    async fn rejected_attempt_aware_submit_can_be_requeued_immediately() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));
        assert!(matches!(
            tracker.acknowledge(1, "attempt-1", Some("attempt-1")),
            AckDisposition::Accepted(None)
        ));

        tracker.remove_matching(1, "attempt-1", 10).unwrap();
        assert!(tracker.queue(1, 10));
    }

    #[tokio::test]
    async fn completed_legacy_attempt_is_temporarily_quarantined() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));
        assert!(matches!(
            tracker.acknowledge(1, "attempt-1", None),
            AckDisposition::Accepted(None)
        ));
        tracker.remove_matching(1, "attempt-1", 10).unwrap();
        assert!(!tracker.queue(1, 109));
        assert!(tracker.queue(1, 110));
    }

    #[tokio::test]
    async fn metadata_failure_does_not_cache_success_over_later_failure() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            10,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));
        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("attempt-1")))
        else {
            panic!("success must claim completion");
        };
        assert!(accepted.request.success);
        drop(accepted);
        assert!(tracker.restore_completing_as_uncertain(1, "attempt-1", 10));
        let mut failure = report(Some("attempt-1"));
        failure.success = false;
        let ReportDisposition::Process(accepted) = tracker.accept_report(failure) else {
            panic!("late failure must be processed without replaying unverified success");
        };
        assert!(!accepted.request.success);
        assert_eq!(semaphore.available_permits(), 1);
        drop(accepted);
        assert!(tracker.restore_completing_as_uncertain(1, "attempt-1", 20));
        // A fresh destination reconciliation supplies the evidence for a metadata retry.
        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("attempt-1")))
        else {
            panic!("reconciled success must be accepted");
        };
        assert!(accepted.request.success);
    }

    #[tokio::test]
    async fn expired_legacy_quarantine_is_pruned_without_requeue() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(2));
        for block_id in [1, 2] {
            assert!(tracker.queue(block_id, 0));
            assert!(tracker.promote(
                block_id,
                attempt(&format!("attempt-{block_id}")),
                u64::MAX,
                semaphore.clone().acquire_owned().await.unwrap(),
            ));
            assert!(matches!(
                tracker.acknowledge(block_id, &format!("attempt-{block_id}"), None),
                AckDisposition::Accepted(None)
            ));
            tracker
                .remove_matching(block_id, &format!("attempt-{block_id}"), 10)
                .unwrap();
        }

        assert_eq!(tracker.quarantine_len(), 2);
        tracker.prune_expired_quarantine(109);
        assert_eq!(tracker.quarantine_len(), 2);
        tracker.prune_expired_quarantine(110);
        assert_eq!(tracker.quarantine_len(), 0);
    }

    #[tokio::test]
    async fn uncertain_reconciliation_is_bounded_and_rescheduled_with_backoff() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(5));
        for block_id in 1..=5 {
            let attempt_id = format!("attempt-{block_id}");
            assert!(tracker.queue(block_id, 0));
            assert!(tracker.promote(
                block_id,
                attempt(&attempt_id),
                u64::MAX,
                semaphore.clone().acquire_owned().await.unwrap(),
            ));
            assert!(tracker.mark_uncertain(block_id, &attempt_id, 10));
        }

        let first_batch = tracker.take_due_uncertain(10, 2);
        assert_eq!(first_batch.len(), 2);
        assert_eq!(tracker.uncertain_queue_len(), 3);
        for reconciliation in first_batch {
            assert!(tracker.reschedule_uncertain(reconciliation, 20));
        }

        assert_eq!(tracker.take_due_uncertain(10, 10).len(), 3);
        assert_eq!(tracker.take_due_uncertain(19, 10).len(), 0);
        let retried = tracker.take_due_uncertain(20, 10);
        assert_eq!(retried.len(), 2);
        assert!(retried.iter().all(|entry| entry.retry_count == 1));
    }

    #[tokio::test]
    async fn stale_uncertain_queue_entry_does_not_match_reused_attempt_id() {
        let tracker = ReplicationTracker::new(0);
        let semaphore = Arc::new(Semaphore::new(2));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-reused"),
            u64::MAX,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));
        assert!(tracker.mark_uncertain(1, "attempt-reused", 10));
        let stale = tracker.take_due_uncertain(10, 1).pop().unwrap();
        tracker.remove_matching(1, "attempt-reused", 10).unwrap();

        assert!(tracker.queue(1, 10));
        assert!(tracker.promote(
            1,
            attempt("attempt-reused"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));
        assert!(tracker.mark_uncertain(1, "attempt-reused", 20));

        assert!(!tracker.is_current_uncertain(&stale));
        assert!(!tracker.reschedule_uncertain(stale, 30));
        assert_eq!(tracker.uncertain_queue_len(), 1);
    }

    #[tokio::test]
    async fn timed_out_attempts_release_all_scheduler_permits() {
        let tracker = ReplicationTracker::new(100);
        let semaphore = Arc::new(Semaphore::new(3));

        for block_id in [1, 2, 3] {
            assert!(tracker.queue(block_id, 0));
            assert!(tracker.promote(
                block_id,
                attempt(&format!("attempt-{block_id}")),
                10,
                semaphore.clone().acquire_owned().await.unwrap(),
            ));
        }
        assert_eq!(semaphore.available_permits(), 0);

        for block_id in [1, 2, 3] {
            assert!(tracker.mark_uncertain(block_id, &format!("attempt-{block_id}"), 10,));
        }

        assert_eq!(semaphore.available_permits(), 3);
        assert_eq!(tracker.inflight_snapshots().len(), 0);
        assert_eq!(tracker.uncertain_count(), 3);
        assert_eq!(tracker.uncertain_queue_len(), 3);
    }

    #[tokio::test]
    async fn timeout_and_report_race_completes_once() {
        let tracker = Arc::new(ReplicationTracker::new(100));
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));

        let barrier = Arc::new(Barrier::new(3));
        let timeout_tracker = tracker.clone();
        let timeout_barrier = barrier.clone();
        let timeout_task = tokio::spawn(async move {
            timeout_barrier.wait().await;
            timeout_tracker.mark_uncertain(1, "attempt-1", 10)
        });
        let report_tracker = tracker.clone();
        let report_barrier = barrier.clone();
        let report_task = tokio::spawn(async move {
            report_barrier.wait().await;
            match report_tracker.accept_report(report(Some("attempt-1"))) {
                ReportDisposition::Process(accepted) => {
                    drop(accepted);
                    report_tracker.finish_completing(1, "attempt-1", 10)
                }
                ReportDisposition::Ignore => false,
                ReportDisposition::Deferred => panic!("attempt-aware report cannot be deferred"),
            }
        });
        barrier.wait().await;
        let marked_uncertain = timeout_task.await.unwrap();
        let report_completed = report_task.await.unwrap();

        assert!(report_completed);
        assert!(marked_uncertain || semaphore.available_permits() == 1);
        assert_eq!(tracker.active_len(), 0);
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[tokio::test]
    async fn old_attempt_does_not_finish_new_attempt() {
        let tracker = ReplicationTracker::new(0);
        let semaphore = Arc::new(Semaphore::new(2));
        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-1"),
            u64::MAX,
            semaphore.clone().acquire_owned().await.unwrap(),
        ));
        tracker.remove_matching(1, "attempt-1", 0).unwrap();

        assert!(tracker.queue(1, 0));
        assert!(tracker.promote(
            1,
            attempt("attempt-2"),
            u64::MAX,
            semaphore.acquire_owned().await.unwrap(),
        ));
        assert!(matches!(
            tracker.accept_report(report(Some("attempt-1"))),
            ReportDisposition::Ignore
        ));
        let ReportDisposition::Process(accepted) = tracker.accept_report(report(Some("attempt-2")))
        else {
            panic!("current attempt must be processed");
        };
        drop(accepted);
        assert!(tracker.finish_completing(1, "attempt-2", 0));
    }

    #[test]
    fn unknown_attempt_does_not_change_active_state() {
        let tracker = ReplicationTracker::new(100);
        assert!(tracker.queue(1, 0));
        assert!(tracker.remove_matching(1, "unknown", 0).is_none());
        assert_eq!(tracker.active_len(), 1);
    }
}
