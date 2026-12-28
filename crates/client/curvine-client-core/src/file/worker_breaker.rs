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

//! Per-worker circuit breaker behind the client's failed-worker exclusion list
//! (#2967).
//!
//! A worker is in one of three states, computed from timestamps on read so no
//! background task is needed:
//!
//! - **Closed**: allocated normally. Transient errors are counted; the
//!   breaker trips once `threshold` of them happen in a row, each within
//!   `window` of the previous one. A hard error trips it at once.
//! - **Open**: excluded from block allocation until `open_ttl` has elapsed
//!   since it tripped. Further failures do not extend the deadline.
//! - **Half-open**: `open_ttl` has elapsed. The worker is allocatable again so
//!   a later block can probe it. Any counted failure re-opens it; a successful
//!   block `complete()` closes it.

use curvine_error::FsError;
use curvine_model::WorkerAddress;
use curvine_runtime::sync::FastRwLock;
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// How a worker error affects the worker's circuit breaker.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FailureClass {
    /// The worker cannot serve requests: trip the breaker immediately.
    Hard,
    /// Possibly a passing hiccup: count toward the consecutive-failure threshold.
    Transient,
    /// The request failed but the worker is healthy: never exclude it.
    Ignore,
}

/// Classify a worker error.
///
/// Only errors listed explicitly are Hard or Ignore. Everything else, including
/// unknown and generic errors, is Transient: the conservative default is to
/// count an error, never to ignore it.
pub fn classify(err: &FsError) -> FailureClass {
    match err {
        // The worker's storage refuses writes. Hard as #2967 specifies: the
        // open period is bounded by `failed_worker_ttl_ms` and followed by a
        // half-open probe, so a worker whose disk frees up recovers.
        FsError::DiskOutOfSpace(_) | FsError::ReadOnly(_) => FailureClass::Hard,

        FsError::IO(e) => match e.source.kind() {
            io::ErrorKind::ConnectionRefused
            | io::ErrorKind::NotConnected
            | io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
            // Local disk-full and read-only IO errors, the same condition
            // as `DiskOutOfSpace` and `ReadOnly` above.
            | io::ErrorKind::StorageFull
            | io::ErrorKind::ReadOnlyFilesystem => FailureClass::Hard,
            _ => FailureClass::Transient,
        },

        // Request-level errors: the worker answered, so it is reachable and
        // serving. `Pipeline` names a different worker id than the one it
        // came from, so it must not count against the sender.
        FsError::BlockNotFound(_)
        | FsError::BlockIsWriting(_)
        | FsError::FileNotFound(_)
        | FsError::Lease(_)
        | FsError::InvalidArgument(_)
        | FsError::InvalidFileSize(_)
        | FsError::Unsupported(_)
        | FsError::NoLocalPath(_)
        | FsError::Expired(_)
        | FsError::AbnormalData(_)
        | FsError::Pipeline(_) => FailureClass::Ignore,

        // Conservative default; never Ignore.
        _ => FailureClass::Transient,
    }
}

/// Breaker tuning, taken from `ClientConf`.
#[derive(Debug, Copy, Clone)]
pub struct BreakerConf {
    /// Consecutive transient failures that trip the breaker (at least 1).
    pub threshold: usize,
    /// Maximum gap between two transient failures that still adds up. `None`
    /// means the count never decays.
    pub window: Option<Duration>,
    /// How long a tripped worker stays excluded.
    pub open_ttl: Duration,
}

impl BreakerConf {
    pub fn new(threshold: usize, window_ms: u64, open_ttl_ms: u64) -> Self {
        Self {
            threshold: threshold.max(1),
            window: (window_ms > 0).then(|| Duration::from_millis(window_ms)),
            open_ttl: Duration::from_millis(open_ttl_ms),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

/// What a recorded failure did to the breaker.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FailureTransition {
    /// The error class is Ignore; nothing changed.
    Ignored,
    /// Counted while closed; `consecutive` is the new count.
    Counted { consecutive: usize },
    /// A hard error opened a closed breaker.
    TrippedHard,
    /// The transient count reached the threshold.
    TrippedThreshold,
    /// A failure during half-open re-opened the breaker.
    Reopened,
    /// Already open; the deadline is unchanged.
    AlreadyOpen,
}

/// What a recorded success did to the breaker.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum SuccessTransition {
    /// The worker was not tracked.
    Untracked,
    /// A closed breaker's transient count was cleared.
    Reset,
    /// A half-open breaker closed.
    Closed,
    /// The breaker is open: a success from a request started before the trip
    /// does not close it early.
    StillOpen,
}

#[derive(Debug)]
struct Entry {
    consecutive: usize,
    last_failure: Instant,
    opened_at: Option<Instant>,
}

impl Entry {
    fn state(&self, conf: &BreakerConf, now: Instant) -> BreakerState {
        match self.opened_at {
            None => BreakerState::Closed,
            Some(t) if now.saturating_duration_since(t) < conf.open_ttl => BreakerState::Open,
            Some(_) => BreakerState::HalfOpen,
        }
    }

    // An entry that no longer affects any decision can be dropped: a closed
    // count that has decayed, or a half-open worker left idle for another
    // full open period.
    fn is_stale(&self, conf: &BreakerConf, now: Instant) -> bool {
        match self.opened_at {
            None => conf
                .window
                .is_some_and(|w| now.saturating_duration_since(self.last_failure) > w),
            Some(t) => {
                now.saturating_duration_since(t)
                    > conf.open_ttl.checked_mul(2).unwrap_or(Duration::MAX)
            }
        }
    }
}

pub struct WorkerBreaker {
    conf: BreakerConf,
    entries: FastRwLock<HashMap<u32, Entry>>,
    // Number of tracked entries, so a success on an untracked worker (the
    // common case on the write hot path) costs one atomic load and no lock.
    tracked: AtomicUsize,
}

impl WorkerBreaker {
    pub fn new(conf: BreakerConf) -> Self {
        Self {
            conf,
            entries: FastRwLock::new(HashMap::new()),
            tracked: AtomicUsize::new(0),
        }
    }

    pub fn conf(&self) -> &BreakerConf {
        &self.conf
    }

    pub fn record_failure(
        &self,
        addr: &WorkerAddress,
        class: FailureClass,
        now: Instant,
    ) -> FailureTransition {
        if class == FailureClass::Ignore {
            return FailureTransition::Ignored;
        }

        let conf = &self.conf;
        let mut entries = self.entries.write();
        entries.retain(|id, e| *id == addr.worker_id || !e.is_stale(conf, now));
        let entry = entries.entry(addr.worker_id).or_insert_with(|| Entry {
            consecutive: 0,
            last_failure: now,
            opened_at: None,
        });

        let transition = match entry.state(conf, now) {
            BreakerState::Open => FailureTransition::AlreadyOpen,
            BreakerState::HalfOpen => {
                entry.opened_at = Some(now);
                entry.consecutive = conf.threshold;
                FailureTransition::Reopened
            }
            BreakerState::Closed => {
                let decayed = conf
                    .window
                    .is_some_and(|w| now.saturating_duration_since(entry.last_failure) > w);
                if decayed {
                    entry.consecutive = 0;
                }
                entry.consecutive += 1;
                if class == FailureClass::Hard {
                    entry.opened_at = Some(now);
                    FailureTransition::TrippedHard
                } else if entry.consecutive >= conf.threshold {
                    entry.opened_at = Some(now);
                    FailureTransition::TrippedThreshold
                } else {
                    FailureTransition::Counted {
                        consecutive: entry.consecutive,
                    }
                }
            }
        };
        entry.last_failure = now;
        self.tracked.store(entries.len(), Ordering::Release);
        transition
    }

    pub fn record_success(&self, worker_id: u32, now: Instant) -> SuccessTransition {
        if self.tracked.load(Ordering::Acquire) == 0 {
            return SuccessTransition::Untracked;
        }
        // Other workers being tracked must not make every healthy complete()
        // take the write lock. Stale entries are still pruned by the next
        // recorded failure or tracked success.
        if !self.entries.read().contains_key(&worker_id) {
            return SuccessTransition::Untracked;
        }

        let conf = &self.conf;
        let mut entries = self.entries.write();
        let transition = match entries.get(&worker_id).map(|e| e.state(conf, now)) {
            None => SuccessTransition::Untracked,
            Some(BreakerState::Open) => SuccessTransition::StillOpen,
            Some(BreakerState::Closed) => {
                entries.remove(&worker_id);
                SuccessTransition::Reset
            }
            Some(BreakerState::HalfOpen) => {
                entries.remove(&worker_id);
                SuccessTransition::Closed
            }
        };
        entries.retain(|_, e| !e.is_stale(conf, now));
        self.tracked.store(entries.len(), Ordering::Release);
        transition
    }

    pub fn state(&self, worker_id: u32, now: Instant) -> BreakerState {
        if self.tracked.load(Ordering::Acquire) == 0 {
            return BreakerState::Closed;
        }
        self.entries
            .read()
            .get(&worker_id)
            .map_or(BreakerState::Closed, |e| e.state(&self.conf, now))
    }

    pub fn is_open(&self, worker_id: u32, now: Instant) -> bool {
        self.state(worker_id, now) == BreakerState::Open
    }

    /// Workers currently excluded from block allocation.
    pub fn open_workers(&self, now: Instant) -> Vec<u32> {
        if self.tracked.load(Ordering::Acquire) == 0 {
            return vec![];
        }
        self.entries
            .read()
            .iter()
            .filter(|(_, e)| e.state(&self.conf, now) == BreakerState::Open)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Number of workers with breaker state (closed with a count, open or
    /// half-open).
    pub fn tracked(&self) -> usize {
        self.tracked.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_core_error::{ErrorExt, ErrorImpl};
    use curvine_error::FsError;
    use std::sync::Arc;

    const TTL: Duration = Duration::from_secs(10);
    const WINDOW: Duration = Duration::from_secs(5);

    fn addr(id: u32) -> WorkerAddress {
        WorkerAddress {
            worker_id: id,
            hostname: format!("worker-{id}"),
            ip_addr: "127.0.0.1".into(),
            rpc_port: 1,
            control_rpc_port: None,
            web_port: 1,
        }
    }

    fn breaker(threshold: usize) -> WorkerBreaker {
        WorkerBreaker::new(BreakerConf::new(
            threshold,
            WINDOW.as_millis() as u64,
            TTL.as_millis() as u64,
        ))
    }

    fn io(kind: io::ErrorKind) -> FsError {
        FsError::io(io::Error::new(kind, "test"))
    }

    #[test]
    fn classify_lists_hard_ignore_and_defaults_to_transient() {
        use FailureClass::*;
        let cases: Vec<(FsError, FailureClass)> = vec![
            (FsError::disk_out_of_space("full"), Hard),
            (FsError::read_only_msg("ro"), Hard),
            (io(io::ErrorKind::ConnectionRefused), Hard),
            (io(io::ErrorKind::NotConnected), Hard),
            (io(io::ErrorKind::AddrNotAvailable), Hard),
            (io(io::ErrorKind::HostUnreachable), Hard),
            (io(io::ErrorKind::NetworkUnreachable), Hard),
            (io(io::ErrorKind::StorageFull), Hard),
            (io(io::ErrorKind::ReadOnlyFilesystem), Hard),
            (FsError::block_not_found(1), Ignore),
            (
                FsError::BlockIsWriting(ErrorImpl::with_source("w".into())),
                Ignore,
            ),
            (FsError::file_not_found("/a"), Ignore),
            (FsError::Lease(ErrorImpl::with_source("l".into())), Ignore),
            (FsError::invalid_argument("x"), Ignore),
            (FsError::block_too_large(1), Ignore),
            (FsError::unsupported("x"), Ignore),
            (FsError::no_local_path("x"), Ignore),
            (FsError::file_expired("/a"), Ignore),
            (
                FsError::AbnormalData(ErrorImpl::with_source("a".into())),
                Ignore,
            ),
            (FsError::pipeline_error(7, "x"), Ignore),
            (io(io::ErrorKind::TimedOut), Transient),
            (io(io::ErrorKind::ConnectionReset), Transient),
            (io(io::ErrorKind::BrokenPipe), Transient),
            (io(io::ErrorKind::UnexpectedEof), Transient),
            (io(io::ErrorKind::Other), Transient),
            (FsError::common("rejected"), Transient),
            (FsError::no_available_worker("none"), Transient),
            (FsError::not_leader("x"), Transient),
        ];
        for (err, expected) in cases {
            assert_eq!(classify(&err), expected, "{err:?}");
        }
    }

    #[test]
    fn classify_sees_through_context_and_rpc_round_trip() {
        let wrapped = io(io::ErrorKind::ConnectionRefused).ctx("failed to write block");
        assert_eq!(classify(&wrapped), FailureClass::Hard);

        // Worker-reported errors arrive decoded. Hard kinds survive the wire.
        for err in [
            FsError::disk_out_of_space("full"),
            FsError::read_only_msg("ro"),
        ] {
            let decoded = FsError::decode(err.encode());
            assert_eq!(classify(&decoded), FailureClass::Hard, "{decoded:?}");
        }
        // A worker-side Timeout decodes to IO(Other): still Transient.
        let elapsed = FsError::Timeout(ErrorImpl::with_source(tokio_elapsed()));
        let decoded = FsError::decode(elapsed.encode());
        assert!(matches!(decoded, FsError::IO(_)));
        assert_eq!(classify(&decoded), FailureClass::Transient);
    }

    #[test]
    fn classify_sees_through_grpc_status_round_trip() {
        // A worker error returned as a gRPC Status classifies exactly as the
        // same error decoded from the ORPC wire, including the Hard kinds.
        for err in [
            FsError::disk_out_of_space("full"),
            FsError::read_only_msg("ro"),
            io(io::ErrorKind::ConnectionRefused),
            FsError::block_not_found(1),
            FsError::BlockIsWriting(ErrorImpl::with_source("w".into())),
            FsError::no_local_path("x"),
            FsError::Timeout(ErrorImpl::with_source(tokio_elapsed())),
        ] {
            let orpc = classify(&FsError::decode(err.encode()));
            let grpc = classify(&curvine_error::grpc::from_status(
                curvine_error::grpc::to_status(&err),
            ));
            assert_eq!(grpc, orpc, "{err:?}");
        }
        for err in [
            FsError::disk_out_of_space("full"),
            FsError::read_only_msg("ro"),
        ] {
            let decoded = curvine_error::grpc::from_status(curvine_error::grpc::to_status(&err));
            assert_eq!(classify(&decoded), FailureClass::Hard, "{decoded:?}");
        }
        // An untyped deadline from the transport is a timeout: Transient.
        let deadline = curvine_error::grpc::from_status(tonic::Status::deadline_exceeded("slow"));
        assert_eq!(classify(&deadline), FailureClass::Transient);
    }

    fn tokio_elapsed() -> tokio::time::error::Elapsed {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            tokio::time::timeout(Duration::from_millis(1), std::future::pending::<()>())
                .await
                .unwrap_err()
        })
    }

    #[test]
    fn single_transient_failure_stays_closed() {
        let b = breaker(3);
        let now = Instant::now();
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Transient, now),
            FailureTransition::Counted { consecutive: 1 }
        );
        assert_eq!(b.state(1, now), BreakerState::Closed);
        assert!(b.open_workers(now).is_empty());
    }

    #[test]
    fn threshold_transient_failures_open() {
        let b = breaker(3);
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Transient, t0);
        b.record_failure(
            &addr(1),
            FailureClass::Transient,
            t0 + Duration::from_secs(1),
        );
        assert!(!b.is_open(1, t0 + Duration::from_secs(1)));
        let t2 = t0 + Duration::from_secs(2);
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Transient, t2),
            FailureTransition::TrippedThreshold
        );
        assert!(b.is_open(1, t2));
        assert_eq!(b.open_workers(t2), vec![1]);
    }

    #[test]
    fn hard_failure_opens_immediately() {
        let b = breaker(3);
        let now = Instant::now();
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Hard, now),
            FailureTransition::TrippedHard
        );
        assert!(b.is_open(1, now));
    }

    #[test]
    fn ignored_failures_never_open() {
        let b = breaker(1);
        let now = Instant::now();
        for _ in 0..100 {
            assert_eq!(
                b.record_failure(&addr(1), FailureClass::Ignore, now),
                FailureTransition::Ignored
            );
        }
        assert_eq!(b.tracked(), 0);
        assert!(!b.is_open(1, now));
    }

    #[test]
    fn failures_further_apart_than_the_window_do_not_add_up() {
        let b = breaker(2);
        let mut now = Instant::now();
        for _ in 0..5 {
            assert_eq!(
                b.record_failure(&addr(1), FailureClass::Transient, now),
                FailureTransition::Counted { consecutive: 1 }
            );
            now += WINDOW + Duration::from_millis(1);
        }
        assert!(!b.is_open(1, now));
    }

    #[test]
    fn zero_window_never_decays() {
        let b = WorkerBreaker::new(BreakerConf::new(2, 0, TTL.as_millis() as u64));
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Transient, t0);
        let late = t0 + Duration::from_secs(3600);
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Transient, late),
            FailureTransition::TrippedThreshold
        );
    }

    #[test]
    fn open_turns_half_open_after_ttl() {
        let b = breaker(1);
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Hard, t0);
        assert_eq!(
            b.state(1, t0 + TTL - Duration::from_millis(1)),
            BreakerState::Open
        );
        assert_eq!(b.state(1, t0 + TTL), BreakerState::HalfOpen);
        assert!(b.open_workers(t0 + TTL).is_empty());
    }

    #[test]
    fn failure_in_half_open_reopens_with_a_fresh_ttl() {
        let b = breaker(3);
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Hard, t0);
        let probe = t0 + TTL + Duration::from_secs(1);
        // A single transient failure is enough while probing.
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Transient, probe),
            FailureTransition::Reopened
        );
        assert!(b.is_open(1, probe + TTL - Duration::from_millis(1)));
        assert_eq!(b.state(1, probe + TTL), BreakerState::HalfOpen);
    }

    #[test]
    fn success_in_half_open_closes() {
        let b = breaker(1);
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Hard, t0);
        assert_eq!(b.record_success(1, t0 + TTL), SuccessTransition::Closed);
        assert_eq!(b.state(1, t0 + TTL), BreakerState::Closed);
        assert_eq!(b.tracked(), 0);
    }

    #[test]
    fn success_while_open_does_not_close_early() {
        let b = breaker(1);
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Hard, t0);
        assert_eq!(b.record_success(1, t0), SuccessTransition::StillOpen);
        assert!(b.is_open(1, t0));
    }

    #[test]
    fn success_in_closed_resets_the_count() {
        let b = breaker(3);
        let now = Instant::now();
        b.record_failure(&addr(1), FailureClass::Transient, now);
        b.record_failure(&addr(1), FailureClass::Transient, now);
        assert_eq!(b.record_success(1, now), SuccessTransition::Reset);
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Transient, now),
            FailureTransition::Counted { consecutive: 1 }
        );
        assert!(!b.is_open(1, now));
        assert_eq!(b.record_success(2, now), SuccessTransition::Untracked);
    }

    #[test]
    fn failures_while_open_do_not_extend_the_deadline() {
        let b = breaker(1);
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Hard, t0);
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Hard, t0 + TTL / 2),
            FailureTransition::AlreadyOpen
        );
        assert_eq!(b.state(1, t0 + TTL), BreakerState::HalfOpen);
    }

    #[test]
    fn zero_threshold_behaves_like_one() {
        let b = breaker(0);
        assert_eq!(b.conf().threshold, 1);
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Transient, Instant::now()),
            FailureTransition::TrippedThreshold
        );
    }

    #[test]
    fn disk_full_io_errors_trip_immediately() {
        // Local ENOSPC / EROFS surface as raw IO errors, not as the
        // DiskOutOfSpace / ReadOnly variants.
        for (id, raw) in [(1, 28), (2, 30)] {
            let err = FsError::io(io::Error::from_raw_os_error(raw)).ctx("write block");
            assert_eq!(classify(&err), FailureClass::Hard, "{err:?}");
            let b = breaker(3);
            let now = Instant::now();
            assert_eq!(
                b.record_failure(&addr(id), classify(&err), now),
                FailureTransition::TrippedHard
            );
            assert!(b.is_open(id, now));
        }
    }

    #[test]
    fn success_on_an_untracked_worker_leaves_others_alone() {
        let b = breaker(3);
        let now = Instant::now();
        b.record_failure(&addr(1), FailureClass::Transient, now);
        b.record_failure(&addr(2), FailureClass::Hard, now);
        assert_eq!(b.record_success(3, now), SuccessTransition::Untracked);
        assert_eq!(b.tracked(), 2);
        assert!(b.is_open(2, now));
        assert_eq!(
            b.record_failure(&addr(1), FailureClass::Transient, now),
            FailureTransition::Counted { consecutive: 2 }
        );
    }

    #[test]
    fn extreme_open_ttl_does_not_overflow() {
        let b = WorkerBreaker::new(BreakerConf {
            threshold: 3,
            window: None,
            open_ttl: Duration::MAX,
        });
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Hard, t0);
        // Both paths run the stale-entry sweep, which doubles open_ttl.
        let later = t0 + Duration::from_secs(3600);
        assert_eq!(
            b.record_failure(&addr(2), FailureClass::Transient, later),
            FailureTransition::Counted { consecutive: 1 }
        );
        assert_eq!(b.record_success(2, later), SuccessTransition::Reset);
        assert!(b.is_open(1, later));
        assert_eq!(b.open_workers(later), vec![1]);
        assert_eq!(b.tracked(), 1);
    }

    #[test]
    fn stale_entries_are_dropped() {
        let b = breaker(3);
        let t0 = Instant::now();
        b.record_failure(&addr(1), FailureClass::Transient, t0);
        b.record_failure(&addr(2), FailureClass::Hard, t0);
        assert_eq!(b.tracked(), 2);
        // Worker 1's count has decayed and worker 2 sat half-open for a full
        // extra open period; touching another worker drops both.
        let later = t0 + TTL * 2 + Duration::from_secs(1);
        b.record_failure(&addr(3), FailureClass::Transient, later);
        assert_eq!(b.tracked(), 1);
        b.record_success(3, later);
        assert_eq!(b.tracked(), 0);
    }

    #[test]
    fn concurrent_updates_keep_a_consistent_state() {
        let b = Arc::new(breaker(3));
        let now = Instant::now();
        let handles: Vec<_> = (0..8u32)
            .map(|t| {
                let b = b.clone();
                std::thread::spawn(move || {
                    for i in 0..1_000u32 {
                        let id = (t + i) % 4;
                        if i % 3 == 0 {
                            b.record_success(id, now);
                        } else {
                            b.record_failure(&addr(id), FailureClass::Transient, now);
                        }
                        let _ = b.open_workers(now);
                    }
                    // Each thread ends by hard-tripping its own worker.
                    b.record_failure(&addr(100 + t), FailureClass::Hard, now);
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let mut open = b.open_workers(now);
        open.sort_unstable();
        for t in 0..8u32 {
            assert!(open.contains(&(100 + t)));
        }
        assert!(b.tracked() >= 8);
    }
}
