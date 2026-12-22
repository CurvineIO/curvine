//  Copyright 2025 OPPO.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use crate::common::UfsFactory;
use crate::master::journal::{
    CompleteFileEntry, DeleteEntry, JournalBatch, JournalEntry, JournalWriter, MkdirEntry,
    ReleaseWriterEntry, RenameEntry,
};
use crate::master::meta::inode::InodeDir;
use crate::master::{Master, MasterMetrics, MountManager, SyncFsDir};
use curvine_config::{ClusterConf, JournalConf};
use curvine_core_error::{err_box, CommonResult};
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::{FileSystem, Path};
use curvine_model::{
    TransferCommand, TransferKind, TransferState, UfsReplayEntry, UfsReplayFailing, UfsReplayOp,
    UfsReplaySkipResult, UfsReplayStatus, UfsReplayUnskipResult, SOURCE_NOT_FOUND_MARKER,
};
use curvine_raft::proto::raft::{AppliedIndex, FsmState};
use curvine_raft::raft::storage::{LogStorage, RocksLogStorage};
use curvine_runtime::common::DurationUnit;
use curvine_runtime::runtime::Runtime;
use curvine_transfer_client::TransferClient;
use curvine_unified_fs::MountValue;
use log::{debug, error, info, warn};
use raft::eraftpb::{Entry, EntryType};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Result of replaying one raft entry in the background worker.
enum Step {
    /// Replayed; carries the watermark when the entry owed a UFS effect.
    Applied(Option<AppliedIndex>),
    /// Leadership was lost while retrying: abandon the entry and re-evaluate
    /// instead of writing a shared UFS the new leader now owns.
    Paused,
    /// The worker must exit because shutdown was requested while backing off.
    Stop,
}

/// How often the worker re-reads the watermarks while it believes it has
/// nothing to do. A UFS copy takes minutes, so polling once a second costs
/// nothing measurable and keeps every wake-up signal out of the design: there
/// is no notification to lose, because there is no notification.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

const STALL_AFTER: Duration = Duration::from_secs(60);

const UFS_PENDING: &str = "pending";
const UFS_STALLED: &str = "stalled";
const UFS_FAILED: &str = "failed";
const UFS_SKIPPED: &str = "skipped";

/// Most indexes one skip or unskip request may name. A skip gives up UFS
/// effects, so it is meant for the handful of entries an operator inspected,
/// not for ranges; the bound also caps the journal reads behind one response,
/// which describes every entry it names.
const MAX_SKIP_INDEXES: usize = 64;

/// The stable log target of every record an operator may have to collect
/// later: it is the target the RPC audit trail uses, so it lands in the audit
/// log file when `master.audit_logging_enabled` routes that target there.
const AUDIT_TARGET: &str = "audit";

/// Outcome of trying to step over an entry that had a skip registered.
enum Skip {
    /// The registration was consumed and the watermark moved; carries the
    /// watermark when a marker has to be journaled for it.
    Done(Option<AppliedIndex>),
    /// The operator withdrew the registration first: the entry is still owed
    /// and has to be replayed.
    Withdrawn,
}

/// The entry the replayer is retrying, kept for the operator status.
struct FailingEntry {
    index: u64,
    failures: u64,
    since: Instant,
    error: String,
    ops: Vec<UfsReplayOp>,
}

/// How long `replay_one` has been retrying its entry, and the stall it has
/// already announced for that streak.
///
/// One value, because the two must restart together. A withdrawn registration
/// restarts the clock (the entry was not being retried under the
/// registration), and the stall announced for the streak that just ended must
/// not silence the one the next streak earns: with a standalone flag the gauge
/// would flip to stalled again while the log stayed quiet about an incident
/// that reopened.
#[derive(Default)]
struct FailingStreak {
    since: Option<Instant>,
    /// The `since` whose stall was announced. Keyed by the streak so an
    /// announcement cannot outlive it, even if only the clock is reset.
    announced: Option<Instant>,
}

impl FailingStreak {
    /// The instant the current streak started.
    fn failed_at(&mut self, now: Instant) -> Instant {
        *self.since.get_or_insert(now)
    }

    /// The entry is owed again after a withdrawn registration: the clock and
    /// the announcement both start over.
    fn withdrew(&mut self) {
        *self = Self::default();
    }

    /// True the first time a streak that has been failing for `elapsed` is
    /// announced as long-running.
    fn announce(&mut self, since: Instant, elapsed: Duration) -> bool {
        if elapsed < STALL_AFTER || self.announced == Some(since) {
            return false;
        }
        self.announced = Some(since);
        true
    }
}

/// The windowed path's failing entry: the index pinning the watermark and the
/// streak tracked for it. Sharing [`FailingStreak`] keeps the clock and its
/// announcement coupled exactly as in `replay_one`.
struct FailingWindow {
    index: u64,
    streak: FailingStreak,
}

#[derive(Default)]
struct ReplayState {
    skips: BTreeSet<u64>,
    failing: Option<FailingEntry>,
    stalled: bool,
}

/// Operator handle on the UFS replayer: what it is stuck on, and the escape
/// hatch that makes it step over an entry without running its UFS effects.
///
/// The skip registry is deliberately in memory only, and replay is
/// leader-local: a registration the replayer has not consumed is dropped as
/// soon as this master stops leading, and the new leader retries that entry
/// itself. A consumed registration is a different matter: the replayer moved
/// `ufs_applied` past the entry and journals that watermark (`record_watermark`,
/// which runs after `consume_skip`), so a master that reads the marker never
/// attempts the entry again, on a leader change or a restart. If that append is
/// lost, the entry is owed again and its effects run once after all;
/// `docs/ufs-replay-skip.md` states that window.
#[derive(Clone)]
pub struct UfsReplayControl {
    is_leader: Arc<AtomicBool>,
    fsm_state: Arc<Mutex<FsmState>>,
    state: Arc<Mutex<ReplayState>>,
    /// Lowest index currently failing in the windowed path and its streak,
    /// so the stall gauge and its log fire once, exactly like `replay_one`.
    /// Shared with `UfsLoader`; `unskip` clears it together with the removed
    /// registration so the next attempt after a withdrawal starts fresh.
    failing_since: Arc<Mutex<Option<FailingWindow>>>,
    // What an entry would do on UFS is read from the journal and, for a
    // release-writer op, from the namespace. Neither is ever touched while
    // `state` is locked.
    log_store: RocksLogStorage,
    fs_dir: SyncFsDir,
}

impl UfsReplayControl {
    fn new(
        is_leader: Arc<AtomicBool>,
        fsm_state: Arc<Mutex<FsmState>>,
        log_store: RocksLogStorage,
        fs_dir: SyncFsDir,
    ) -> Self {
        Self {
            is_leader,
            fsm_state,
            state: Default::default(),
            failing_since: Arc::new(Mutex::new(None)),
            log_store,
            fs_dir,
        }
    }

    // The state is plain data that every writer leaves consistent, so a
    // poisoned lock is still safe to read.
    fn state(&self) -> MutexGuard<'_, ReplayState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `(ufs_applied, applied]`.
    fn owed_range(&self) -> FsResult<(u64, u64)> {
        match self.fsm_state.lock() {
            Ok(state) => Ok((state.ufs_applied.index, state.applied.index)),
            Err(e) => err_box!("fsm_state lock poisoned: {}", e),
        }
    }

    pub fn status(&self) -> FsResult<UfsReplayStatus> {
        let (ufs_applied, applied) = self.owed_range()?;
        let state = self.state();
        Ok(UfsReplayStatus {
            applied,
            ufs_applied,
            pending: applied.saturating_sub(ufs_applied),
            stalled: state.stalled,
            is_leader: self.is_leader.load(Ordering::Acquire),
            skip_indexes: state.skips.iter().copied().collect(),
            failing: state.failing.as_ref().map(|failing| UfsReplayFailing {
                index: failing.index,
                failures: failing.failures,
                failing_for_ms: failing.since.elapsed().as_millis() as u64,
                error: failing.error.clone(),
                ops: failing.ops.clone(),
            }),
        })
    }

    /// The indexes of a request as one bounded audit field. A request is
    /// audited before it is validated, so an oversized one must not become an
    /// arbitrarily long line.
    pub fn audit_indexes(indexes: &[u64]) -> String {
        const AUDITED_INDEXES: usize = 8;
        format!(
            "count={} first={:?}",
            indexes.len(),
            &indexes[..indexes.len().min(AUDITED_INDEXES)]
        )
    }

    /// The distinct indexes a request names, ascending.
    fn named_indexes(action: &str, indexes: &[u64]) -> FsResult<BTreeSet<u64>> {
        if indexes.is_empty() {
            return Err(FsError::invalid_argument(format!(
                "ufs replay {}: no journal index given",
                action
            )));
        }
        if indexes.len() > MAX_SKIP_INDEXES {
            return Err(FsError::invalid_argument(format!(
                "ufs replay {}: {} indexes given, at most {} are accepted per request",
                action,
                indexes.len(),
                MAX_SKIP_INDEXES
            )));
        }
        Ok(indexes.iter().copied().collect())
    }

    fn check_leading(&self, action: &str) -> FsResult<()> {
        if self.is_leader.load(Ordering::Acquire) {
            return Ok(());
        }
        err_box!(
            "ufs replay {}: the UFS replayer of this master is not running (it is not the \
             leader, or has not finished taking over); retry on the active master",
            action
        )
    }

    /// Register journal indexes whose UFS effects the replayer must not run.
    ///
    /// A skip cannot be undone once the replayer consumed it, so the request
    /// has to name the entry it means. Without `force` that is the entry the
    /// replayer is failing on and nothing else: a mistyped index is refused
    /// instead of giving up the effects of an entry nobody looked at. With
    /// `force` any index still owed is accepted, which is how an entry ahead
    /// of the replayer is registered. One bad index rejects the whole request.
    ///
    /// The result describes every named entry, so the caller sees what the
    /// registration gives up while `unskip` can still withdraw it. `origin`
    /// says who asked and only goes to the log.
    pub fn skip(
        &self,
        indexes: &[u64],
        force: bool,
        origin: &str,
    ) -> FsResult<UfsReplaySkipResult> {
        let named = Self::named_indexes("skip", indexes)?;
        {
            // Leadership is read under the state lock, so a demotion cannot
            // clear the registry between this check and the insert.
            let mut state = self.state();
            self.check_leading("skip")?;
            let (from, to) = self.owed_range()?;
            if let Some(index) = named.iter().find(|x| **x <= from || **x > to) {
                return Err(FsError::invalid_argument(format!(
                    "ufs replay skip: index {} is outside the owed range ({}, {}]",
                    index, from, to
                )));
            }
            if !force {
                let failing = state.failing.as_ref().map(|x| x.index);
                if let Some(index) = named.iter().find(|x| Some(**x) != failing) {
                    let reason = match failing {
                        Some(failing) => format!(
                            "index {} is not the entry the replayer is failing on ({})",
                            index, failing
                        ),
                        None => format!(
                            "the replayer is not failing on any entry, so index {} is not stuck",
                            index
                        ),
                    };
                    return Err(FsError::invalid_argument(format!(
                        "ufs replay skip: {}; skipping any other owed entry has to be forced \
                         (`cv ufs-replay skip --any`, or \"force\": true over HTTP)",
                        reason
                    )));
                }
            }
            state.skips.extend(&named);
        }
        // The registration is not journaled; this line is the only trace of
        // one that a leader change drops before the replayer consumes it.
        warn!(
            "ufs replay: skip registered on operator request from {} for entries {:?} \
             (force={})",
            origin, named, force
        );
        let entries = named
            .iter()
            .map(|index| self.describe_index(*index))
            .collect();
        Ok(UfsReplaySkipResult {
            status: self.status()?,
            entries,
        })
    }

    /// Withdraw registrations the replayer has not consumed yet.
    ///
    /// Consuming a registration and moving the watermark past its entry happen
    /// under the state lock (`consume_skip`), and so does the removal here.
    /// An index reported as withdrawn was therefore removed in time and its
    /// entry is replayed as usual; any other index had no registration left,
    /// either because the replayer is already past the entry or because it
    /// was never registered on this leader.
    pub fn unskip(&self, indexes: &[u64], origin: &str) -> FsResult<UfsReplayUnskipResult> {
        let named = Self::named_indexes("unskip", indexes)?;
        let mut withdrawn = Vec::new();
        let mut not_registered = Vec::new();
        {
            let mut state = self.state();
            self.check_leading("unskip")?;
            for index in named {
                if state.skips.remove(&index) {
                    withdrawn.push(index);
                    self.invalidate_window_failure(index);
                    if state.failing.as_ref().is_some_and(|f| f.index == index) {
                        state.failing = None;
                    }
                } else {
                    not_registered.push(index);
                }
            }
        }
        warn!(
            "ufs replay: skip withdrawn on operator request from {} for entries {:?}; no \
             registration was left for {:?}",
            origin, withdrawn, not_registered
        );
        Ok(UfsReplayUnskipResult {
            status: self.status()?,
            withdrawn,
            not_registered,
        })
    }

    fn is_registered(&self, index: u64) -> bool {
        self.state().skips.contains(&index)
    }

    /// A withdrawn registration restarts the entry's attempts, so a failure
    /// recorded while it stood must not make the next one look long-running.
    /// Clears the clock and the announcement together, like `FailingStreak::withdrew`.
    fn invalidate_window_failure(&self, index: u64) {
        if let Ok(mut failing) = self.failing_since.lock() {
            if failing.as_ref().is_some_and(|f| f.index == index) {
                *failing = None;
            }
        }
    }

    /// Consume the registration of `index` and run `advance`, which moves the
    /// watermark past the entry, as one step under the state lock. Returns
    /// false, without advancing, when the registration is gone. A failed
    /// `advance` leaves the registration in place.
    ///
    /// `advance` only takes the `fsm_state` lock, in the order `skip` already
    /// takes the two.
    fn consume_skip(
        &self,
        index: u64,
        advance: impl FnOnce() -> CommonResult<()>,
    ) -> CommonResult<bool> {
        let mut state = self.state();
        if !state.skips.contains(&index) {
            return Ok(false);
        }
        advance()?;
        state.skips.remove(&index);
        Ok(true)
    }

    /// What the journal entry at `index` would do on UFS. Reads the journal
    /// and possibly the namespace: never call it with `state` locked.
    fn describe_index(&self, index: u64) -> UfsReplayEntry {
        let described = match self.log_store.scan_entries(index, index + 1) {
            Ok(entries) if entries.len() == 1 && entries[0].index == index => {
                self.describe_entry(&entries[0]).map_err(|e| e.to_string())
            }
            Ok(_) => Err(format!("journal entry {} is not on disk", index)),
            Err(e) => Err(format!("reading journal entry {} failed: {}", index, e)),
        };
        match described {
            Ok(ops) => UfsReplayEntry {
                index,
                ops,
                error: None,
            },
            Err(error) => UfsReplayEntry {
                index,
                ops: Vec::new(),
                error: Some(error),
            },
        }
    }

    fn describe_entry(&self, entry: &Entry) -> CommonResult<Vec<UfsReplayOp>> {
        let (_, ops) = UfsLoader::decode_ufs_ops(entry)?;
        Ok(ops.iter().map(|op| self.describe_op(op)).collect())
    }

    fn describe_op(&self, op: &JournalEntry) -> UfsReplayOp {
        let (kind, path, dst) = match op {
            JournalEntry::Mkdir(e) => ("mkdir", e.path.clone(), None),
            JournalEntry::CompleteFile(e) => ("complete_file", e.path.clone(), None),
            JournalEntry::Rename(e) => ("rename", e.src.clone(), Some(e.dst.clone())),
            JournalEntry::Delete(e) => ("delete", e.path.clone(), None),
            // The entry only names the inode; show where it lives now.
            JournalEntry::ReleaseWriter(e) => {
                let path = self.fs_dir.read().get_inode_path(e.ino);
                let path = match path.map(Path::from_str) {
                    Ok(Ok(path)) => path.full_path().to_string(),
                    _ => format!("inode:{}", e.ino),
                };
                ("release_writer", path, None)
            }
            _ => ("other", String::new(), None),
        };
        UfsReplayOp {
            kind: kind.to_string(),
            path,
            dst,
        }
    }

    fn record_failure(
        &self,
        index: u64,
        since: Instant,
        error: String,
        ops: impl FnOnce() -> Vec<UfsReplayOp>,
    ) {
        {
            let mut state = self.state();
            if let Some(failing) = state.failing.as_mut().filter(|x| x.index == index) {
                failing.failures += 1;
                // Callers that only know the current attempt pass `now` on
                // every retry (scan failures); keep the earliest instant so the
                // reported age still grows. A withdrawal clears this record in
                // `unskip`, so the restarted streak starts fresh.
                if since < failing.since {
                    failing.since = since;
                }
                failing.error = error;
                return;
            }
        }

        // Describing the ops decodes the entry and reads `fs_dir`, so it runs
        // outside the registry lock: status and skip requests must not wait
        // on the namespace lock.
        let ops = ops();
        self.state().failing = Some(FailingEntry {
            index,
            failures: 1,
            since,
            error,
            ops,
        });
    }

    /// The replayer moved past `index`. A skip that lost the race against a
    /// successful retry is dropped here too, so it cannot linger in the status.
    fn entry_done(&self, index: u64) {
        let mut state = self.state();
        state.failing = None;
        state.skips = state.skips.split_off(&(index + 1));
    }

    /// Returns the previous value.
    fn set_stalled(&self, stalled: bool) -> bool {
        std::mem::replace(&mut self.state().stalled, stalled)
    }

    /// Drop everything leader-local. Leadership is re-read under the state
    /// lock, so a registration `skip` accepted from a leader that took over
    /// since the caller looked is not wiped.
    fn clear_unless_leader(&self) {
        let mut state = self.state();
        if !self.is_leader.load(Ordering::Acquire) {
            *state = ReplayState::default();
        }
    }
}

/// How often an export in flight is polled. The replayer runs one entry at a
/// time, so this is a single status RPC per interval, and a UFS copy takes
/// minutes: a coarse interval costs nothing and keeps the transfer service out
/// of the replay loop.
const EXPORT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Who submits the journal write-back transfers. The transfer store dedups on
/// `(submitter, client_request_id)`, so this has to stay stable across restarts
/// for replay retries to keep converging on one job.
use curvine_model::JOURNAL_EXPORT_SUBMITTER as EXPORT_SUBMITTER;

/// One export transfer the replayer is waiting on.
struct ExportJob {
    job_id: String,
    run_id: u64,
    state: TransferState,
}

#[derive(Clone)]
pub struct UfsLoader {
    /// Mount lookup for the replay path. Only fs_mode mounts owe a UFS effect.
    mount_manager: Arc<MountManager>,
    ufs_factory: Arc<UfsFactory>,
    /// Loopback to the transfer service that performs the write-back.
    transfer: TransferClient,
    fs_dir: SyncFsDir,
    copy_timeout: Duration,

    // ---- asynchronous UFS replay ----
    //
    // The metadata apply loop never touches UFS: a slow or failing object store
    // cannot stall raft apply, and every UFS op below is idempotent, so a role
    // change may abandon an entry and the next leader redoes it.
    /// Local leadership. UFS is a single writer shared by the whole cluster, so
    /// followers must never repeat these effects.
    is_leader: Arc<AtomicBool>,
    /// Set at shutdown. The worker polls it like every other input, so there is
    /// no signal that can be missed.
    stopped: Arc<AtomicBool>,
    /// The log is the work queue: `(ufs_applied, applied]` needs its UFS side
    /// effects, and this worker reads it directly instead of buffering entries.
    log_store: RocksLogStorage,
    journal_writer: Arc<JournalWriter>,
    fsm_state: Arc<Mutex<FsmState>>,
    retry_interval: Duration,
    metrics: &'static MasterMetrics,
    control: UfsReplayControl,
    /// Independent entries applied concurrently; `1` is the historical
    /// one-entry-per-cycle behaviour.
    window: usize,
    /// Entries beyond the watermark that already applied, waiting for an
    /// earlier index to finish: index -> the marker that entry would publish.
    /// Bounded by the window policy (never planned past a persistent hole).
    completed: Arc<Mutex<BTreeMap<u64, (AppliedIndex, bool)>>>,
}

/// What one journal entry would do on UFS, for window planning.
#[derive(Default)]
struct EntryPlan {
    /// UFS keys the entry writes. Two entries sharing one never overlap.
    keys: Vec<String>,
    /// Rename and delete order the keys under them: the entry runs alone.
    barrier: bool,
}

/// Consume the contiguous run of completed entries starting at `from + 1`.
///
/// Returns the last entry's index here (for the in-memory watermark, which
/// advances even when an entry owed nothing) and the last entry that owed a
/// UFS effect (the marker). A hole stops the run: nothing past it may be
/// covered by the watermark.
fn drain_prefix(
    completed: &mut BTreeMap<u64, (AppliedIndex, bool)>,
    from: u64,
) -> (Option<AppliedIndex>, Option<AppliedIndex>) {
    let mut reached: Option<AppliedIndex> = None;
    let mut marker: Option<AppliedIndex> = None;
    let mut cursor = from;
    while let Some((applied, owed)) = completed.remove(&(cursor + 1)) {
        cursor += 1;
        if owed {
            marker = Some(applied.clone());
        }
        reached = Some(applied);
    }
    (reached, marker)
}

/// How many of `plans` one window may apply at once.
///
/// Cut before a barrier (which then runs alone) so a rename or a delete never
/// overlaps the writes it orders, and before an entry that shares a key with an
/// earlier one, so the object writes to one file keep their journal order.
fn window_len(plans: &[EntryPlan], window: usize) -> usize {
    let mut taken: BTreeSet<&str> = BTreeSet::new();
    let mut n = 0;
    for plan in plans.iter().take(window.max(1)) {
        if plan.barrier {
            return if n == 0 { 1 } else { n };
        }
        if plan.keys.iter().any(|k| taken.contains(k.as_str())) {
            return n;
        }
        for k in &plan.keys {
            taken.insert(k.as_str());
        }
        n += 1;
    }
    n
}

/// The window the replayer runs with: `0` is the historical sequential
/// replayer, and nothing may build a window past
/// [`JournalConf::MAX_UFS_REPLAY_WINDOW`].
///
/// `ClusterConf::validate` rejects an oversized value at load, but a
/// `JournalConf` can also reach the loader without going through that pipeline
/// (tests, embedded construction), so the ceiling is applied here too.
fn replay_window(configured: usize) -> usize {
    configured.clamp(1, JournalConf::MAX_UFS_REPLAY_WINDOW)
}

/// One applied window entry: the marker it would publish and whether it owed
/// a UFS effect.
type WindowSuccess = (AppliedIndex, bool);

/// One entry that failed in a window: its index and the error of that attempt.
type WindowFailure = (u64, String);

/// Split one window's results into the successes to remember and the failures
/// to report.
///
/// Every success is kept, including the ones behind a failure: re-applying
/// them would redo their UFS effect on every retry. Every failure is kept too:
/// the lowest index pins the watermark, but one window can fail on several
/// entries at once and an operator has to see all of them.
fn classify_window_results(
    batch: &[Entry],
    results: Vec<CommonResult<(AppliedIndex, bool)>>,
) -> (BTreeMap<u64, WindowSuccess>, Vec<WindowFailure>) {
    let mut successes = BTreeMap::new();
    let mut failures = Vec::new();
    for (entry, result) in batch.iter().zip(results) {
        match result {
            Ok(applied) => {
                successes.insert(entry.index, applied);
            }
            Err(e) => failures.push((entry.index, e.to_string())),
        }
    }
    (successes, failures)
}

/// Builds the transfer client the master dispatches jobs through: the journal
/// write-back exports, and the first-mount auto resync.
///
/// A configured standalone `transfer.endpoints` is used as-is. Otherwise transfer
/// runs inside this master, and the loopback is pinned to this master's own RPC
/// endpoint rather than the whole master set: only the leader replays UFS effects
/// and only the leader's embedded transfer scheduler runs, so a submit that
/// landed on a follower would sit in that follower's in-memory store forever.
pub(crate) fn master_transfer_client(
    conf: &ClusterConf,
    rt: Arc<Runtime>,
) -> FsResult<TransferClient> {
    if !conf.transfer.endpoints.is_empty() {
        return TransferClient::with_rt(conf, rt);
    }
    let mut loopback = conf.clone();
    loopback.transfer.endpoints = vec![conf.master_addr().to_string()];
    TransferClient::with_rt(&loopback, rt)
}

impl UfsLoader {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        mount_manager: Arc<MountManager>,
        ufs_factory: Arc<UfsFactory>,
        transfer: TransferClient,
        fs_dir: SyncFsDir,
        conf: &JournalConf,
        log_store: RocksLogStorage,
        journal_writer: Arc<JournalWriter>,
        fsm_state: Arc<Mutex<FsmState>>,
    ) -> CommonResult<Self> {
        let copy_timeout = match DurationUnit::from_str(&conf.ufs_copy_timeout) {
            Ok(unit) => unit.as_duration(),
            Err(e) => {
                warn!(
                    "Invalid ufs_copy_timeout value '{}': {}. Falling back to default 20min",
                    conf.ufs_copy_timeout, e
                );
                Duration::from_secs(20 * 60)
            }
        };

        let is_leader = Arc::new(AtomicBool::new(false));
        let control = UfsReplayControl::new(
            is_leader.clone(),
            fsm_state.clone(),
            log_store.clone(),
            fs_dir.clone(),
        );
        let window = replay_window(conf.ufs_replay_window);
        if conf.ufs_replay_window > window {
            warn!(
                "journal.ufs_replay_window {} is above the ceiling {}; replaying with {}",
                conf.ufs_replay_window,
                JournalConf::MAX_UFS_REPLAY_WINDOW,
                window
            );
        }
        Ok(Self {
            mount_manager,
            ufs_factory,
            transfer,
            fs_dir,
            copy_timeout,
            is_leader,
            stopped: Arc::new(AtomicBool::new(false)),
            log_store,
            journal_writer,
            fsm_state,
            retry_interval: Duration::from_secs(conf.retry_interval_secs),
            metrics: Master::get_metrics()?,
            control,
            window,
            completed: Arc::new(Mutex::new(BTreeMap::new())),
        })
    }

    /// Publish local leadership. UFS is a single writer shared by the whole
    /// cluster, so the worker only replays while this node leads.
    pub fn set_leader(&self, is_leader: bool) {
        self.is_leader.store(is_leader, Ordering::Release);
        if !is_leader {
            // Unconsumed registrations are leader-local: the next leader
            // retries those entries itself, and the operator re-issues the
            // skip there if one still fails. Entries this leader already
            // stepped over stay skipped, their watermark is journaled.
            self.control.clear_unless_leader();
        }
    }

    pub fn control(&self) -> &UfsReplayControl {
        &self.control
    }

    /// Ask the replayer to exit. It notices within one poll interval.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    fn fsm_state_snapshot(&self) -> CommonResult<FsmState> {
        match self.fsm_state.lock() {
            Ok(state) => Ok(state.clone()),
            Err(e) => err_box!("fsm_state lock poisoned: {}", e),
        }
    }

    fn publish_ufs(&self, kind: &str, value: i64) {
        self.metrics
            .journal_ufs
            .with_label_values(&[kind])
            .set(value);
    }

    fn note_replay_failure(&self) {
        self.metrics
            .journal_ufs
            .with_label_values(&[UFS_FAILED])
            .inc();
    }

    /// Replay every UFS side effect the watermarks still owe.
    ///
    /// Progress lives entirely in `ufs_applied`: there is no in-memory queue to
    /// lose on restart, and a replayed entry that was already applied is a no-op
    /// because every UFS op is idempotent.
    pub async fn run(&self) {
        if self.window > 1 {
            self.run_windowed().await;
            return;
        }
        while self.cycle().await {
            // One entry per cycle is mostly synchronous work (decode, watermark,
            // lock), so a long backlog would never hit an await point. Yield
            // after every entry instead of monopolising the runtime thread.
            tokio::task::yield_now().await;
        }
        info!("ufs replayer stopped");
    }

    /// One poll cycle: replay the single entry the watermarks owe next.
    async fn cycle(&self) -> bool {
        if !self.is_leader.load(Ordering::Acquire) {
            self.clear_progress();
            self.control.clear_unless_leader();
            return self.idle().await;
        }

        let Some((from, to)) = self.owed_range() else {
            return self.idle().await;
        };

        if from >= to {
            return self.idle().await;
        }

        // Exactly one entry per cycle. `scan_entries` silently skips a missing
        // key, so a wider window could advance `ufs_applied` past side effects
        // that never ran; a single index makes the hole impossible to miss, and
        // losing leadership then abandons at most one entry.
        let next = from + 1;
        let mut entries = match self.log_store.scan_entries(next, next + 1) {
            Ok(entries) => entries,
            Err(e) => {
                error!(
                    "ufs replay: scanning journal entry {} failed, retrying: {}",
                    next, e
                );
                self.control.record_failure(
                    next,
                    Instant::now(),
                    format!("scanning journal entry {} failed: {}", next, e),
                    Vec::new,
                );
                return self.sleep_or_stop(None).await;
            }
        };
        if entries.len() != 1 || entries[0].index != next {
            self.report_gap(from, next);
            return self.idle().await;
        }

        let entry = entries.remove(0);
        match self.replay_one(&entry).await {
            Step::Applied(reached) => {
                self.record_watermark(reached);
                true
            }
            Step::Paused => true,
            Step::Stop => false,
        }
    }

    /// Windowed replay: apply independent entries concurrently, but advance
    /// `ufs_applied` only over the contiguous prefix that completed.
    ///
    /// Ordering that object stores need is kept by the plan, not by a lock:
    /// rename and delete entries run alone, and no two entries in one window
    /// write the same UFS key. Everything else is idempotent, so a crash or a
    /// leadership change after an entry applied but before its marker only
    /// makes the next leader redo it.
    async fn run_windowed(&self) {
        while self.cycle_windowed().await {
            tokio::task::yield_now().await;
        }
        self.clear_window_state();
        info!("ufs replayer stopped");
    }

    fn clear_window_state(&self) {
        if let Ok(mut completed) = self.completed.lock() {
            completed.clear();
        }
        if let Ok(mut failing) = self.control.failing_since.lock() {
            *failing = None;
        }
    }

    async fn cycle_windowed(&self) -> bool {
        if !self.is_leader.load(Ordering::Acquire) {
            self.clear_progress();
            self.clear_window_state();
            self.control.clear_unless_leader();
            return self.idle().await;
        }

        let Some((from, to)) = self.owed_range() else {
            return self.idle().await;
        };
        if from >= to {
            // Nothing is owed: applied-ahead results, if any, are already
            // covered by the watermark and would only grow this map.
            self.clear_window_state();
            return self.idle().await;
        }

        let mut next = from + 1;
        let mut entries: Vec<Entry> = Vec::new();
        let mut plans: Vec<EntryPlan> = Vec::new();
        let ahead_limit = self.window.saturating_mul(4).max(1);

        while next <= to && plans.len() < self.window {
            if self.is_completed(next) {
                if self.completed_len() > ahead_limit {
                    break;
                }
                next += 1;
                continue;
            }

            // An operator skip runs alone: it advances the watermark itself
            // and performs none of the entry's UFS effects, so it must not be
            // folded into a window that also applies its neighbours.
            if self.control.is_registered(next) {
                if !entries.is_empty() {
                    break;
                }
                let mut scanned = match self.log_store.scan_entries(next, next + 1) {
                    Ok(scanned) => scanned,
                    Err(e) => {
                        self.control.record_failure(
                            next,
                            Instant::now(),
                            format!("scanning journal entry {} failed: {}", next, e),
                            Vec::new,
                        );
                        warn!(
                            "ufs replay: scanning journal entry {} failed, retrying: {}",
                            next, e
                        );
                        return self.sleep_or_stop(Some(next)).await;
                    }
                };
                if scanned.len() != 1 || scanned[0].index != next {
                    self.report_gap(from, next);
                    return self.idle().await;
                }
                let entry = scanned.remove(0);
                return match self.skip_entry(&entry) {
                    // The operator withdrew the registration first: the entry
                    // is owed again and the next cycle replays it. Its
                    // attempts restart, so a failure recorded under the
                    // registration must not make the next one look long-running.
                    Ok(Skip::Withdrawn) => {
                        self.control.invalidate_window_failure(next);
                        true
                    }
                    Ok(Skip::Done(reached)) => {
                        self.control.invalidate_window_failure(next);
                        self.control.entry_done(next);
                        self.clear_stall();
                        self.record_watermark(reached);
                        true
                    }
                    Err(e) => {
                        self.note_replay_failure();
                        let _ = self.owed_range();
                        self.note_window_stall(next);
                        let since = self.failure_since(next);
                        self.control.record_failure(next, since, e.to_string(), || {
                            self.control.describe_entry(&entry).unwrap_or_default()
                        });
                        warn!("ufs replay: skip of entry {} failed, retrying: {}", next, e);
                        self.sleep_or_stop(Some(next)).await
                    }
                };
            }

            let mut scanned = match self.log_store.scan_entries(next, next + 1) {
                Ok(entries) => entries,
                Err(e) => {
                    self.note_replay_failure();
                    warn!(
                        "ufs replay: scanning journal entry {} failed, retrying: {}",
                        next, e
                    );
                    self.control.record_failure(
                        next,
                        Instant::now(),
                        format!("scanning journal entry {} failed: {}", next, e),
                        Vec::new,
                    );
                    return self.sleep_or_stop(Some(next)).await;
                }
            };
            if scanned.len() != 1 || scanned[0].index != next {
                // A hole in front of readable entries: stop in front of it, as
                // the sequential path does, but keep what is already planned.
                if entries.is_empty() {
                    self.report_gap(from, next);
                    return self.idle().await;
                }
                break;
            }
            let entry = scanned.remove(0);

            // A decode failure is surfaced by applying the entry on its own.
            let plan = match Self::decode_ufs_ops(&entry) {
                Ok((_, ops)) => Self::entry_plan(&ops),
                Err(_) => EntryPlan {
                    keys: Vec::new(),
                    barrier: true,
                },
            };
            let barrier = plan.barrier;
            plans.push(plan);
            entries.push(entry);
            next += 1;
            if barrier {
                break;
            }
        }

        let take = window_len(&plans, self.window);
        let batch: Vec<Entry> = entries.into_iter().take(take).collect();

        if batch.is_empty() {
            // Only applied-ahead entries owe anything: let the marker catch up
            // if the contiguous prefix allows it.
            if self.advance_window(from).is_none() {
                return self.idle().await;
            }
            return true;
        }

        let results =
            futures::future::join_all(batch.iter().map(|entry| self.apply_entry_ufs(entry))).await;
        let (successes, failures) = classify_window_results(&batch, results);
        if let Ok(mut completed) = self.completed.lock() {
            completed.extend(successes);
        }

        let advanced = self.advance_window(from);
        if let Some((index, _)) = failures.first() {
            // A demotion or a shutdown interrupts an in-flight export; that is
            // not a failing entry and must not be counted or slept on.
            if !self.is_leader.load(Ordering::Acquire) {
                self.clear_window_state();
                return true;
            }
            if self.stopped.load(Ordering::Acquire) {
                return false;
            }
            // Count and log every failed entry, not only the lowest: one
            // window can fail on several entries at once, while only the
            // lowest one pins the watermark and the stall gauge. The registry
            // is fed too, so `cv ufs-replay status|skip` describes the same
            // entries the sequential path would report.
            self.note_window_stall(*index);
            for (failed, message) in &failures {
                self.note_replay_failure();
                let since = self.failure_since(*failed);
                let entry = batch.iter().find(|entry| entry.index == *failed);
                self.control
                    .record_failure(*failed, since, message.clone(), || {
                        entry
                            .and_then(|entry| self.control.describe_entry(entry).ok())
                            .unwrap_or_default()
                    });
                warn!(
                    "ufs replay failed at index {}, retrying in {:?}: {}",
                    failed, self.retry_interval, message
                );
            }
            // A skip registered for the pinned entry cuts the back-off short,
            // exactly like the sequential path.
            return self.sleep_or_stop(Some(*index)).await;
        }

        if let Some(reached) = &advanced {
            self.clear_stall();
            // Everything up to `reached` is done: drop the failure record and
            // the skip registrations it covers, so the status stops reporting
            // an entry the replayer has moved past.
            self.control.entry_done(reached.index);
            if let Ok(mut failing) = self.control.failing_since.lock() {
                *failing = None;
            }
        }
        true
    }

    /// Track the entry that pins the watermark in the windowed path and
    /// publish the stall after the same window the sequential path uses, so
    /// `journal_ufs{stalled}` stays honest when one entry pins compaction.
    ///
    /// Counting and the per-entry log line belong to the caller: a window can
    /// fail on several entries at once.
    fn note_window_stall(&self, index: u64) {
        let mut stalled = false;
        let mut announce = false;
        if let Ok(mut failing) = self.control.failing_since.lock() {
            let now = Instant::now();
            if !matches!(failing.as_ref(), Some(failed) if failed.index == index) {
                *failing = Some(FailingWindow {
                    index,
                    streak: FailingStreak::default(),
                });
            }
            if let Some(failed) = failing.as_mut() {
                let since = failed.streak.failed_at(now);
                let elapsed = since.elapsed();
                if elapsed >= STALL_AFTER {
                    stalled = true;
                    if failed.streak.announce(since, elapsed) {
                        announce = true;
                    }
                }
            }
        }
        if stalled {
            self.set_stalled(true);
        }
        if announce {
            error!(
                "ufs replay: entry {} has been failing for at least {:?} with \
                 ufs_replay_window={}; the UFS backlog cannot drain and journal \
                 compaction stays pinned at ufs_applied",
                index, STALL_AFTER, self.window
            );
        }
    }

    /// When `index` started failing, for the operator status. Mirrors what
    /// [`Self::note_window_stall`] recorded for the pinned entry.
    fn failure_since(&self, index: u64) -> Instant {
        match self.control.failing_since.lock() {
            Ok(failing) => match failing.as_ref() {
                Some(failed) if failed.index == index => {
                    failed.streak.since.unwrap_or_else(Instant::now)
                }
                _ => Instant::now(),
            },
            Err(_) => Instant::now(),
        }
    }

    /// Advance the in-memory watermark over the contiguous run of completed
    /// entries, and journal one marker per run when any entry in it owed a UFS
    /// effect. Runs of pure-metadata entries advance the watermark without a
    /// marker: a marker is itself a journal entry, so writing one per run would
    /// feed the replayer forever.
    fn advance_window(&self, from: u64) -> Option<AppliedIndex> {
        // A demoted master must not publish a watermark: the next leader
        // replays the same suffix, which is idempotent.
        if !self.is_leader.load(Ordering::Acquire) {
            return None;
        }
        let (reached, marker) = {
            let Ok(mut completed) = self.completed.lock() else {
                return None;
            };
            drain_prefix(&mut completed, from)
        };
        let reached = reached?;
        if let Err(e) = self.advance(reached.clone()) {
            warn!("ufs replay: advancing the watermark failed: {}", e);
            return None;
        }
        self.record_watermark(marker);
        Some(reached)
    }

    fn is_completed(&self, index: u64) -> bool {
        self.completed
            .lock()
            .map(|completed| completed.contains_key(&index))
            .unwrap_or(false)
    }

    fn completed_len(&self) -> usize {
        self.completed
            .lock()
            .map(|completed| completed.len())
            .unwrap_or(0)
    }

    /// Apply one entry's UFS effects without touching the watermark: the window
    /// advances it once, over the contiguous prefix.
    ///
    /// Returns the marker the entry would publish: `None` when it owed no UFS
    /// effect, matching what the sequential path records.
    async fn apply_entry_ufs(&self, entry: &Entry) -> CommonResult<(AppliedIndex, bool)> {
        let (applied, ops) = Self::decode_ufs_ops(entry)?;
        for op in &ops {
            self.apply_entry(op).await?;
        }
        Ok((applied, !ops.is_empty()))
    }

    /// What one entry would do on UFS, for window planning.
    fn entry_plan(ops: &[JournalEntry]) -> EntryPlan {
        let mut plan = EntryPlan::default();
        for op in ops {
            match op {
                JournalEntry::Mkdir(e) => plan.keys.push(e.path.clone()),
                JournalEntry::CompleteFile(e) => {
                    plan.keys.push(e.path.clone());
                    // `complete_file` exports by inode id, not by the path the
                    // entry recorded: keep both as keys.
                    plan.keys.push(format!("#{}", e.file.id));
                }
                JournalEntry::Rename(e) => {
                    plan.barrier = true;
                    plan.keys.push(e.src.clone());
                    plan.keys.push(e.dst.clone());
                }
                JournalEntry::Delete(e) => {
                    plan.barrier = true;
                    plan.keys.push(e.path.clone());
                }
                // Flushing a writer can race the export of the same file.
                JournalEntry::ReleaseWriter(_) => plan.barrier = true,
                _ => {}
            }
        }
        plan
    }

    /// Drain the owed range through the windowed path. Test-only, mirrors
    /// `drain_replay_for_test` for a loader built with `ufs_replay_window > 1`.
    #[doc(hidden)]
    pub async fn drain_windowed_for_test(&self) -> CommonResult<()> {
        let was_leader = self.is_leader.swap(true, Ordering::Release);
        let result = async {
            loop {
                let (from, to) = self.replay_range()?;
                if from >= to {
                    return Ok(());
                }
                if !self.cycle_windowed().await {
                    return err_box!("ufs replay stopped before draining ({}, {}]", from, to);
                }
                if self.replay_range()?.0 == from {
                    return err_box!(
                        "ufs replay made no progress at index {}, owes ({}, {}]",
                        from,
                        from,
                        to
                    );
                }
            }
        }
        .await;
        self.is_leader.store(was_leader, Ordering::Release);
        result
    }

    /// Drain the owed range one entry per cycle, the way the replayer task does
    /// it. Test-only: the replayer is not spawned when the journal system runs
    /// in testing mode, so a test that has to observe a caught-up UFS watermark
    /// drives the same loop here instead.
    #[doc(hidden)]
    pub async fn drain_replay_for_test(&self) -> CommonResult<()> {
        let was_leader = self.is_leader.swap(true, Ordering::Release);
        let result = async {
            loop {
                let (from, to) = self.replay_range()?;
                if from >= to {
                    return Ok(());
                }
                if !self.cycle().await {
                    return err_box!("ufs replay stopped before draining ({}, {}]", from, to);
                }
                if self.replay_range()?.0 == from {
                    return err_box!(
                        "ufs replay made no progress at index {}, owes ({}, {}]",
                        from,
                        from,
                        to
                    );
                }
            }
        }
        .await;
        self.is_leader.store(was_leader, Ordering::Release);
        result
    }

    /// `(ufs_applied, applied]`, or `None` when the range cannot be read.
    fn owed_range(&self) -> Option<(u64, u64)> {
        match self.replay_range() {
            Ok((from, to)) => {
                self.publish_ufs(UFS_PENDING, to.saturating_sub(from) as i64);
                Some((from, to))
            }
            Err(e) => {
                if self.enter_stall() {
                    error!(
                        "ufs replay: cannot read the watermarks, the UFS backlog cannot drain: {}",
                        e
                    );
                }
                None
            }
        }
    }

    fn clear_progress(&self) {
        self.publish_ufs(UFS_PENDING, 0);
        self.set_stalled(false);
    }

    /// A registered skip cannot pass a missing entry: the replayer never
    /// holds it, so there is no term to build the watermark from, and a hole
    /// in the log is a broken invariant that must not be stepped over
    /// silently. The status names the index so the operator can tell this
    /// apart from an entry that fails on UFS.
    fn report_gap(&self, from: u64, next: u64) {
        self.control.record_failure(
            next,
            Instant::now(),
            format!(
                "journal entry {} is not on disk; a skip cannot pass a missing entry",
                next
            ),
            Vec::new,
        );
        if self.enter_stall() {
            error!(
                "ufs replay: metadata invariant broken, ufs replay is stuck at index {}, \
                 but journal entry {} is not on disk; the UFS backlog cannot drain while \
                 compaction stays pinned at ufs_applied",
                from, next
            );
        }
    }

    /// Publish the stall flag to the gauge and the operator status. Returns
    /// the previous value.
    fn set_stalled(&self, stalled: bool) -> bool {
        self.publish_ufs(UFS_STALLED, stalled as i64);
        self.control.set_stalled(stalled)
    }

    fn enter_stall(&self) -> bool {
        !self.set_stalled(true)
    }

    fn clear_stall(&self) {
        self.set_stalled(false);
    }

    /// One marker per replayed entry: a follower only needs the latest
    /// watermark to resume from. Losing the marker of a replayed entry is
    /// harmless because a follower that promotes replays the unmarked suffix,
    /// which is idempotent. A skipped entry is the exception: replaying it runs
    /// the effects the operator gave up, so it is the one case where a lost
    /// marker changes what the UFS sees. The skip itself was logged, with its
    /// operations, when it was consumed.
    fn record_watermark(&self, reached: Option<AppliedIndex>) {
        if !self.is_leader.load(Ordering::Acquire) {
            return;
        }
        let Some(applied) = reached else {
            return;
        };
        if let Err(e) =
            self.journal_writer
                .log_ufs_applied(applied.op_id, applied.term, applied.index)
        {
            warn!(
                "ufs replay: recording watermark {} failed, continuing: {}",
                applied.index, e
            );
        }
    }

    /// Sleep one poll interval. Returns false when shutdown was requested.
    async fn idle(&self) -> bool {
        if self.stopped.load(Ordering::Acquire) {
            return false;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
        !self.stopped.load(Ordering::Acquire)
    }

    /// Back off before retrying a failed entry, in poll sized steps so shutdown
    /// is still noticed promptly. A skip registered for `retrying` ends the
    /// back-off early, so the operator does not wait out the retry interval.
    async fn sleep_or_stop(&self, retrying: Option<u64>) -> bool {
        let mut left = self.retry_interval;
        while !left.is_zero() {
            let step = left.min(POLL_INTERVAL);
            tokio::time::sleep(step).await;
            if self.stopped.load(Ordering::Acquire) {
                return false;
            }
            if retrying.is_some_and(|index| self.control.is_registered(index)) {
                return true;
            }
            left = left.saturating_sub(step);
        }
        true
    }

    /// `(ufs_applied, applied]`: what metadata apply already committed but the
    /// UFS side effect has not caught up with yet.
    pub(super) fn replay_range(&self) -> CommonResult<(u64, u64)> {
        let state = self.fsm_state_snapshot()?;
        Ok((state.ufs_applied.index, state.applied.index))
    }

    /// Apply one raft entry's UFS effects.
    async fn replay_one(&self, entry: &Entry) -> Step {
        let mut streak = FailingStreak::default();

        loop {
            if !self.is_leader.load(Ordering::Acquire) {
                return Step::Paused;
            }
            if self.stopped.load(Ordering::Acquire) {
                return Step::Stop;
            }

            // A registered skip is honoured before every attempt, so one that
            // arrives while the entry is failing applies on the next retry.
            let attempt = if self.control.is_registered(entry.index) {
                match self.skip_entry(entry) {
                    Ok(Skip::Done(reached)) => Ok(reached),
                    // Start over: the entry is owed again, and leadership and
                    // shutdown are re-read before it is attempted. The failing
                    // clock restarts with the attempt: the entry was not being
                    // retried while the registration stood, so counting that
                    // time would report the first failure after a withdrawal as
                    // long-running (and raise `stalled`) although it just
                    // resumed. The announced stall restarts with it, or a
                    // second stall on this entry would only show on the gauge.
                    Ok(Skip::Withdrawn) => {
                        streak.withdrew();
                        continue;
                    }
                    Err(e) => Err(e),
                }
            } else {
                self.replay_entry(entry).await
            };
            match attempt {
                Ok(reached) => {
                    self.control.entry_done(entry.index);
                    self.clear_stall();
                    return Step::Applied(reached);
                }
                Err(e) => {
                    // A demotion (or shutdown) interrupts an in-flight UFS
                    // effect, for instance the export wait below. The entry is
                    // not failing, so do not count it, do not sleep, and do not
                    // touch the watermark: the next leader redoes the entry
                    // and its own submit dedups onto the same transfer job.
                    if !self.is_leader.load(Ordering::Acquire) {
                        return Step::Paused;
                    }
                    if self.stopped.load(Ordering::Acquire) {
                        return Step::Stop;
                    }

                    self.note_replay_failure();
                    let _ = self.owed_range();

                    let since = streak.failed_at(Instant::now());
                    self.control
                        .record_failure(entry.index, since, e.to_string(), || {
                            self.control.describe_entry(entry).unwrap_or_default()
                        });
                    let elapsed = since.elapsed();
                    if elapsed >= STALL_AFTER {
                        self.set_stalled(true);
                        if streak.announce(since, elapsed) {
                            error!(
                                "ufs replay: entry {} has been failing for {:?}, the UFS \
                                 backlog cannot drain and journal compaction stays pinned at \
                                 ufs_applied: {}",
                                entry.index, elapsed, e
                            );
                        }
                    }
                    warn!(
                        "ufs replay failed at index {}, retrying in {:?}: {}",
                        entry.index, self.retry_interval, e
                    );
                    if !self.sleep_or_stop(Some(entry.index)).await {
                        return Step::Stop;
                    }
                }
            }
        }
    }

    /// Replay one raft entry's UFS effects and advance the watermark. Returns
    /// the watermark when the entry owed a UFS effect.
    pub(super) async fn replay_entry(&self, entry: &Entry) -> CommonResult<Option<AppliedIndex>> {
        let (applied, ops) = Self::decode_ufs_ops(entry)?;
        for op in &ops {
            self.apply_entry(op).await?;
        }
        self.advance(applied.clone())?;
        Ok((!ops.is_empty()).then_some(applied))
    }

    /// Advance the watermark past `entry` exactly as a successful replay
    /// would, without running any of its UFS effects.
    ///
    /// The entry is decoded and described first, outside the registry lock.
    /// The registration is then consumed and the watermark advanced in one
    /// step, so a withdrawal either comes first and wins (`Skip::Withdrawn`,
    /// nothing moved) or finds the registration gone and reports that.
    fn skip_entry(&self, entry: &Entry) -> CommonResult<Skip> {
        let (applied, owes_marker, skipped) = match Self::decode_ufs_ops(entry) {
            Ok((applied, ops)) => {
                let skipped: Vec<String> = ops
                    .iter()
                    .map(|op| {
                        let op = self.control.describe_op(op);
                        match op.dst {
                            Some(dst) => format!("{} {} -> {}", op.kind, op.path, dst),
                            None => format!("{} {}", op.kind, op.path),
                        }
                    })
                    .collect();
                (applied, !ops.is_empty(), skipped.join(", "))
            }
            // An entry that cannot be decoded can never be replayed, so it is
            // the one a skip must always get past. Its ops are unknown: the
            // marker is journaled regardless, or the next leader would stick
            // on the same entry again.
            Err(e) => (Self::build_applied(entry), true, e.to_string()),
        };

        if !self
            .control
            .consume_skip(entry.index, || self.advance(applied.clone()))?
        {
            return Ok(Skip::Withdrawn);
        }
        self.metrics
            .journal_ufs
            .with_label_values(&[UFS_SKIPPED])
            .inc();
        warn!(
            "ufs replay: entry {} skipped on operator request, its UFS effects were NOT \
             performed: [{}]",
            entry.index, skipped
        );
        // The same record in the audit trail's format, so the entries that
        // have to be reconciled by hand can be listed after the fact.
        info!(
            target: AUDIT_TARGET,
            "cmd=UfsReplaySkipped ok=true ip= src=ufs-replay-skipped index={} ops=[{}] dst=",
            entry.index, skipped
        );
        Ok(Skip::Done(owes_marker.then_some(applied)))
    }

    /// The watermark `entry` advances to, and the ops of it that owe a UFS
    /// effect. The watermark carries the ids of the last op of the batch.
    fn decode_ufs_ops(entry: &Entry) -> CommonResult<(AppliedIndex, Vec<JournalEntry>)> {
        let mut applied = Self::build_applied(entry);
        if entry.get_entry_type() != EntryType::EntryNormal || entry.data.is_empty() {
            return Ok((applied, Vec::new()));
        }

        let batch = match JournalBatch::decode(&entry.data) {
            Ok(batch) => batch,
            Err(e) => return err_box!("cannot decode journal entry {}: {}", entry.index, e),
        };
        let mut ops = Vec::new();
        for op_entry in batch.batch {
            applied.op_id = op_entry.op_id();
            applied.rpc_id = op_entry.rpc_id();

            match &op_entry {
                JournalEntry::Mkdir(_)
                | JournalEntry::CompleteFile(_)
                | JournalEntry::Rename(_)
                | JournalEntry::Delete(_)
                | JournalEntry::ReleaseWriter(_) => ops.push(op_entry),
                _ => continue,
            }
        }
        Ok((applied, ops))
    }

    fn build_applied(entry: &Entry) -> AppliedIndex {
        AppliedIndex {
            term: entry.term,
            index: entry.index,
            ..Default::default()
        }
    }

    /// Advance `ufs_applied` for one replayed entry.
    fn advance(&self, applied: AppliedIndex) -> CommonResult<()> {
        let mut state = match self.fsm_state.lock() {
            Ok(state) => state,
            Err(e) => return err_box!("fsm_state lock poisoned: {}", e),
        };
        if applied.index >= state.ufs_applied.index {
            state.ufs_applied = applied;
        }
        self.metrics
            .journal_ufs_applied
            .set(state.ufs_applied.index as i64);
        Ok(())
    }

    pub fn get_real_path(&self, inode_id: i64) -> FsResult<Path> {
        let path = self.fs_dir.read().get_inode_path(inode_id)?;
        Ok(Path::from_str(path)?)
    }

    /// Resolves the mount of `path` and returns its UFS side.
    ///
    /// Same resolution the load-job manager used to provide: mount table ->
    /// `MountValue` -> toggled path, restricted to fs_mode mounts because only
    /// those owe a UFS side effect.
    fn get_mnt(&self, path: &Path) -> FsResult<Option<(Path, Arc<MountValue>)>> {
        match self.mount_manager.get_mount_info(path)? {
            Some(info) => {
                let mnt = self.ufs_factory.get_mnt(&info)?;
                if !mnt.info.is_fs_mode() {
                    return Ok(None);
                }
                Ok(Some((mnt.toggle_path(path)?, mnt)))
            }
            None => Ok(None),
        }
    }

    async fn mkdir_parent(&self, path: &Path, mnt: &MountValue) -> FsResult<()> {
        if let Some(parent) = mnt.info.get_ufs_path(path)?.parent()? {
            mnt.ufs()?.mkdir(&parent, true).await?;
        }
        Ok(())
    }

    async fn mkdir_with_parent_retry(&self, path: &Path, mnt: &MountValue) -> FsResult<bool> {
        let ufs_path = mnt.info.get_ufs_path(path)?;
        match mnt.ufs()?.mkdir(&ufs_path, false).await {
            Ok(created) => Ok(created),
            Err(FsError::FileNotFound(_)) => {
                self.mkdir_parent(path, mnt).await?;
                mnt.ufs()?.mkdir(&ufs_path, false).await
            }
            Err(e) => Err(e),
        }
    }

    /// Copies one file back to its UFS, bounded by a single `ufs_copy_timeout`
    /// deadline.
    ///
    /// The deadline covers **submit and completion together**, exactly as it did
    /// for the load-job runner: submitting has to snapshot the cluster and reach
    /// the transfer service, and a copy that then outlives its budget keeps the
    /// journal watermark pinned. A timeout cancels the transfer and fails the
    /// entry, so the watermark does not advance and the replay retries it.
    pub async fn submit_export_task(&self, path: &Path, mnt: &MountValue) -> FsResult<()> {
        let deadline = tokio::time::Instant::now() + self.copy_timeout;
        let job = match tokio::time::timeout_at(deadline, self.dispatch_export(path, mnt)).await {
            Ok(result) => result?,
            Err(_) => {
                return err_box!(
                    "export of {} timed out after {:?} before it was submitted",
                    path.full_path(),
                    self.copy_timeout
                )
            }
        };

        match tokio::time::timeout_at(deadline, self.wait_export(&job)).await {
            Ok(result) => result,
            Err(_) => {
                // A transfer left running past its deadline keeps copying in the
                // background; stop it so the failure is final.
                if let Err(err) = self.transfer.cancel(&job.job_id, Some(job.run_id)).await {
                    warn!(
                        "cancel expired export transfer {} failed: {}",
                        job.job_id, err
                    );
                }
                err_box!(
                    "export of {} timed out after {:?} (transfer {})",
                    path.full_path(),
                    self.copy_timeout,
                    job.job_id
                )
            }
        }
    }

    /// Submits the export of `path` and returns the transfer to wait on.
    ///
    /// The request id is derived from `(source, target)` alone, so a journal
    /// replay retry lands on the job of the attempt it is retrying. That dedup is
    /// permanent, so a *terminal* job is what a later export of the same path
    /// finds, and `retry` is the transfer equivalent of what the load-job runner
    /// did with a terminal job context: forget it and dispatch again.
    ///
    /// `Completed` is retried too, unlike a load. A path rewritten in Curvine has
    /// a new `CompleteFile` entry but the same `(source, target)`, so adopting a
    /// completed job would drop the new content instead of writing it back.
    async fn dispatch_export(&self, path: &Path, mnt: &MountValue) -> FsResult<ExportJob> {
        let submitted = self
            .transfer
            .submit(self.export_command(path, mnt)?)
            .await?;
        let job = ExportJob {
            job_id: submitted.job_id,
            run_id: submitted.run_id,
            state: TransferState::from(submitted.state),
        };

        if !job.state.is_terminal() {
            return Ok(job);
        }

        debug!(
            "export transfer {} for {} is {:?}, dispatching a fresh attempt",
            job.job_id,
            path.full_path(),
            job.state
        );
        let retried = self.transfer.retry(&job.job_id).await?;
        Ok(ExportJob {
            job_id: retried.job_id,
            run_id: retried.run_id,
            state: TransferState::from(retried.state),
        })
    }

    fn export_command(&self, path: &Path, mnt: &MountValue) -> FsResult<TransferCommand> {
        let source = path.clone_uri();
        let target = mnt.info.get_ufs_path(path)?.clone_uri();
        let mut command = TransferCommand {
            kind: TransferKind::Export,
            client_request_id: export_request_id(&source, &target),
            source_path: source,
            target_path: target,
            submitter: EXPORT_SUBMITTER.to_string(),
            tenant: String::new(),
            options: Default::default(),
            files: Vec::new(),
        };
        // The legacy write-back always wrote the UFS target: `check_already_loaded`
        // never skipped a CV source, and the export task created the UFS object
        // with overwrite=true. `overwrite=false` is *not* a "skip when already
        // done" here -- the transfer worker rejects any existing target before
        // copying -- and would fail the common case of re-exporting an updated
        // file, pinning the replay watermark for good.
        command.set_overwrite(true);
        Ok(command)
    }

    /// Polls the export until it is terminal. Returns `Ok` on `Completed` and on
    /// a source that disappeared between apply and replay.
    async fn wait_export(&self, job: &ExportJob) -> FsResult<()> {
        let mut state = job.state;
        let mut message = String::new();

        // `submit`/`retry` report the state but not the progress message, so a
        // terminal state can arrive here with no detail at all. Fetch the
        // status once so the first iteration classifies it exactly like a later
        // poll would: a vanished source still skips, and a failure carries its
        // reason instead of an empty suffix.
        if state.is_terminal() {
            let status = self.transfer.status(&job.job_id).await?;
            state = TransferState::from(status.state);
            message = status.progress.message;
        }

        loop {
            // A demoted leader must not keep waiting on (or driving) an export:
            // the new leader replays the same entry and submits its own
            // idempotent copy. Return an error the caller maps to `Step::Paused`
            // so the watermark stays put. The transfer itself is deliberately
            // left running -- cancelling it could race the new leader's submit.
            if !self.is_leader.load(Ordering::Acquire) {
                return err_box!(
                    "leadership lost while waiting for export transfer {}; leaving the entry to the next leader",
                    job.job_id
                );
            }

            match state {
                TransferState::Completed => return Ok(()),
                TransferState::Failed => {
                    // A vanished source is the replay's expected no-op: the file
                    // was deleted (or renamed) after the entry was applied, so
                    // there is nothing left to copy back. The load-job runner
                    // surfaced this as `FsError::FileNotFound` from dispatch.
                    if message.contains(SOURCE_NOT_FOUND_MARKER) {
                        info!(
                            "source of export transfer {} is gone, skipping: {}",
                            job.job_id, message
                        );
                        return Ok(());
                    }
                    return err_box!("export transfer {} failed: {}", job.job_id, message);
                }
                TransferState::Canceled => {
                    return err_box!("export transfer {} was canceled: {}", job.job_id, message)
                }
                TransferState::PartialSuccess => {
                    return err_box!(
                        "export transfer {} partially succeeded: {}",
                        job.job_id,
                        message
                    )
                }
                TransferState::Pending
                | TransferState::Planning
                | TransferState::Dispatching
                | TransferState::Running
                | TransferState::Canceling => {}
            }

            tokio::time::sleep(EXPORT_POLL_INTERVAL).await;
            let status = self.transfer.status(&job.job_id).await?;
            state = TransferState::from(status.state);
            message = status.progress.message;
        }
    }

    pub async fn apply_entry(&self, entry: &JournalEntry) -> CommonResult<()> {
        match entry {
            JournalEntry::Mkdir(e) => self.mkdir(e).await,
            JournalEntry::CompleteFile(e) => self.complete_file(e).await,
            JournalEntry::Rename(e) => self.rename(e).await,
            JournalEntry::Delete(e) => self.delete(e).await,
            JournalEntry::ReleaseWriter(e) => self.release_writer(e).await,
            _ => Ok(()),
        }
    }

    fn dir_still_at(&self, dir: &InodeDir, path: &Path) -> CommonResult<bool> {
        match self.fs_dir.read().get_inode_path(dir.id) {
            Ok(current) => Ok(current == path.full_path()),
            Err(FsError::FileNotFound(_)) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// True when `ufs_path` is the UFS location a mount on `mount_ufs_path`
    /// points at, whatever the trailing-slash spelling of either.
    fn is_ufs_mount_root(mount_ufs_path: &str, ufs_path: &Path) -> FsResult<bool> {
        let root = Path::from_str(mount_ufs_path)?;
        Ok(ufs_path.full_path().trim_end_matches('/') == root.full_path().trim_end_matches('/'))
    }

    pub async fn mkdir(&self, e: &MkdirEntry) -> CommonResult<()> {
        let path = Path::from_str(&e.path)?;
        let Some((ufs_path, mnt)) = self.get_mnt(&path)? else {
            return Ok(());
        };

        // `mount` creates the mount point in the namespace before it registers
        // the mount, so by the time this entry is replayed it resolves to the
        // UFS root. That directory is the mount's precondition, not something
        // the namespace created: on an object store "create the root" is a
        // bucket creation request, which fails for good and stalls the replay.
        if Self::is_ufs_mount_root(&mnt.info.ufs_path, &ufs_path)? {
            debug!(
                "mkdir: {} is the root of mount {}, nothing to create on UFS",
                e.path, mnt.info.ufs_path
            );
            return Ok(());
        }

        // A retried batch replays this entry after the rename that moved the
        // inode, so the stale path must not be recreated on UFS.
        if !self.dir_still_at(&e.dir, &path)? {
            debug!(
                "mkdir: inode {} is no longer at {}, skipping the UFS create",
                e.dir.id, e.path
            );
            return Ok(());
        }

        self.mkdir_with_parent_retry(&path, &mnt).await?;
        Ok(())
    }

    pub async fn complete_file(&self, e: &CompleteFileEntry) -> CommonResult<()> {
        if !e.file.is_complete() || e.file.ufs_only() {
            return Ok(());
        }

        let entry_path = Path::from_str(&e.path)?;
        let Some((_, mnt)) = self.get_mnt(&entry_path)? else {
            return Ok(());
        };

        // Rebuild via inode id so rename-after-open still exports to the live path.
        // Only fall back to e.path on typed not-found; store / corruption errors propagate.
        let path = match self.get_real_path(e.file.id) {
            Ok(path) => path,
            Err(FsError::FileNotFound(_)) => {
                warn!(
                    "complete_file: inode {} not found, fallback to entry.path={}",
                    e.file.id, e.path
                );
                entry_path
            }
            Err(err) => return Err(err.into()),
        };
        self.submit_export_task(&path, &mnt).await?;
        Ok(())
    }

    pub async fn rename(&self, e: &RenameEntry) -> CommonResult<()> {
        let src = Path::from_str(&e.src)?;
        let dst = Path::from_str(&e.dst)?;
        if let Some((src_ufs_path, mnt)) = self.get_mnt(&src)? {
            // Same reasoning as in `delete`: a live mount point cannot be
            // renamed, so this entry predates the mount.
            if Self::is_ufs_mount_root(&mnt.info.ufs_path, &src_ufs_path)? {
                warn!(
                    "rename: {} -> {} predates mount {} and names its root, leaving the UFS alone",
                    e.src, e.dst, mnt.info.ufs_path
                );
                return Ok(());
            }
            let ufs = mnt.ufs()?;
            if !ufs.exists(&src_ufs_path).await? {
                warn!(
                    "rename: src file not exists: {}, exporting dst {}",
                    src_ufs_path,
                    dst.full_path()
                );
                if let Some((_, dst_mnt)) = self.get_mnt(&dst)? {
                    // Keep journal apply aligned with fs_mode's durable export contract.
                    self.submit_export_task(&dst, &dst_mnt).await?;
                }
                return Ok(());
            }

            let src_dst_path = mnt.info.get_ufs_path(&dst)?;
            if ufs.fs_kind().support_rename() {
                match ufs.rename(&src_ufs_path, &src_dst_path).await {
                    Ok(_) => {}
                    Err(e @ FsError::FileNotFound(_)) => {
                        if !ufs.exists(&src_ufs_path).await? {
                            return Err(e.into());
                        }
                        self.mkdir_parent(&dst, &mnt).await?;
                        ufs.rename(&src_ufs_path, &src_dst_path).await?;
                    }
                    Err(e) => return Err(e.into()),
                }
                Ok(())
            } else {
                ufs.delete(&src_ufs_path, true).await?;
                self.submit_export_task(&dst, &mnt).await?;
                Ok(())
            }
        } else {
            Ok(())
        }
    }

    /// Export a file that became complete because its last writer was released.
    ///
    /// The metadata side of the entry is already applied on the leader, so the
    /// stored inode tells us whether any writer remains. Reading it under the
    /// guard and exporting outside it keeps the export from stalling metadata
    /// writes.
    pub async fn release_writer(&self, e: &ReleaseWriterEntry) -> CommonResult<()> {
        let exportable = {
            let fs_dir = self.fs_dir.read();
            match fs_dir.store.get_inode(e.ino, None)? {
                Some(inode) => match inode.as_file_ref() {
                    Ok(file) => file.is_complete() && !file.ufs_only(),
                    Err(_) => false,
                },
                None => false,
            }
        };
        if !exportable {
            return Ok(());
        }

        let path = match self.get_real_path(e.ino) {
            Ok(path) => path,
            Err(FsError::FileNotFound(_)) => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        let Some((_, mnt)) = self.get_mnt(&path)? else {
            return Ok(());
        };
        self.submit_export_task(&path, &mnt).await?;
        Ok(())
    }

    pub async fn delete(&self, e: &DeleteEntry) -> CommonResult<()> {
        let path = Path::from_str(&e.path)?;
        let Some((ufs_path, mnt)) = self.get_mnt(&path)? else {
            return Ok(());
        };
        // Entries resolve against the live mount table, and the namespace
        // refuses to delete a mount point. An entry that maps to a mount's root
        // was therefore journaled before the path was recreated and mounted:
        // replaying it would recursively delete everything the mount exposes.
        if Self::is_ufs_mount_root(&mnt.info.ufs_path, &ufs_path)? {
            warn!(
                "delete: {} predates mount {} and names its root, leaving the UFS alone",
                e.path, mnt.info.ufs_path
            );
            return Ok(());
        }
        // `delete` stats the path itself, so an `exists` pre-check only adds
        // round trips and turns a racing delete into a retried entry. A missing
        // object is the expected steady state here, not an error.
        match mnt.ufs()?.delete(&ufs_path, true).await {
            Ok(_) => Ok(()),
            Err(FsError::FileNotFound(_)) => {
                debug!("delete: {} not on UFS, nothing to remove", ufs_path);
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }
}

/// Request id of the write-back transfer for `(source, target)`.
///
/// Derived from the paths alone -- no entry index, time or attempt counter -- so
/// every replay of the same entry converges on one transfer job instead of
/// stacking copies of the same file. The kind is part of the id through
/// `TransferCommand::default_client_request_id`, which the unified filesystem
/// uses for its own exports, so the two never share a job.
fn export_request_id(source: &str, target: &str) -> String {
    TransferCommand::default_client_request_id(TransferKind::Export, source, target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::journal::{JournalLoader, JournalSystem, MountEntry};
    use curvine_config::MasterConf;
    use curvine_model::{AccessMode, MountOptions, WriteType};
    use curvine_raft::raft::storage::AppStorage;
    use curvine_runtime::common::Utils;
    use curvine_runtime::runtime::RpcRuntime;
    use raft::StateRole;
    use std::fs;
    use std::path::PathBuf;

    fn plan(keys: &[&str], barrier: bool) -> EntryPlan {
        EntryPlan {
            keys: keys.iter().map(|k| k.to_string()).collect(),
            barrier,
        }
    }

    #[test]
    fn drain_prefix_stops_at_holes_and_marks_only_ufs_effects() {
        let applied = |index: u64| AppliedIndex {
            index,
            ..Default::default()
        };

        // A hole in front of a completed entry advances nothing.
        let mut completed = BTreeMap::new();
        completed.insert(2u64, (applied(2), true));
        assert_eq!(drain_prefix(&mut completed, 0), (None, None));
        assert_eq!(completed.len(), 1);

        // A contiguous run drains in one step; the marker is the last entry
        // that owed a UFS effect, not necessarily the last entry.
        completed.insert(1u64, (applied(1), false));
        completed.insert(3u64, (applied(3), true));
        completed.insert(4u64, (applied(4), false));
        let (reached, marker) = drain_prefix(&mut completed, 0);
        assert_eq!(reached.map(|a| a.index), Some(4));
        assert_eq!(
            marker.map(|a| a.index),
            Some(3),
            "a trailing entry with no UFS effect must not push the marker"
        );
        assert!(completed.is_empty());

        // Pure-metadata runs advance the watermark and write no marker: a
        // marker is itself a journal entry and would feed the replayer.
        let mut meta_only = BTreeMap::new();
        meta_only.insert(5u64, (applied(5), false));
        let (reached, marker) = drain_prefix(&mut meta_only, 4);
        assert_eq!(reached.map(|a| a.index), Some(5));
        assert!(marker.is_none());
    }

    #[test]
    fn window_cuts_at_barriers_and_shared_keys() {
        // A barrier in front of the window cuts everything after it.
        assert_eq!(
            window_len(
                &[plan(&["a"], false), plan(&["b"], false), plan(&[], true)],
                8
            ),
            2
        );
        // A leading barrier runs alone.
        assert_eq!(window_len(&[plan(&[], true), plan(&["a"], false)], 8), 1);
        // Two entries writing one key keep their journal order.
        assert_eq!(
            window_len(&[plan(&["a"], false), plan(&["a"], false)], 8),
            1
        );
        // The window itself is the ceiling.
        assert_eq!(
            window_len(
                &[
                    plan(&["a"], false),
                    plan(&["b"], false),
                    plan(&["c"], false)
                ],
                2
            ),
            2
        );
        assert_eq!(window_len(&[], 8), 0);
    }

    // The mount point maps to the mount's UFS path however that was spelled;
    // a directory below it never does.
    #[test]
    fn replay_window_clamps_to_the_sequential_floor_and_the_ceiling() {
        // `0` keeps meaning the historical one-entry-per-cycle replayer, and a
        // typo past the ceiling never reaches the join_all in cycle_windowed.
        assert_eq!(replay_window(0), 1);
        assert_eq!(replay_window(1), 1);
        assert_eq!(replay_window(4), 4);
        assert_eq!(
            replay_window(JournalConf::MAX_UFS_REPLAY_WINDOW),
            JournalConf::MAX_UFS_REPLAY_WINDOW
        );
        assert_eq!(replay_window(100_000), JournalConf::MAX_UFS_REPLAY_WINDOW);
    }

    #[test]
    fn classify_window_results_keeps_every_failure() {
        let entry = |index: u64| Entry {
            index,
            ..Default::default()
        };
        let applied = |index: u64| AppliedIndex {
            index,
            ..Default::default()
        };
        let batch = [entry(7), entry(8), entry(9)];
        let failure = |message: &str| -> CommonResult<WindowSuccess> { err_box!(message) };

        // A success behind two failures is still remembered (re-applying it
        // would redo its UFS effect), and both failures survive classification:
        // an operator has to see every poisoned entry of the window.
        let (successes, failures) = classify_window_results(
            &batch,
            vec![
                failure("export transfer failed"),
                Ok((applied(8), true)),
                failure("mkdir failed"),
            ],
        );

        assert_eq!(
            successes.keys().copied().collect::<Vec<_>>(),
            vec![8],
            "a success behind a failure must still be remembered"
        );
        assert_eq!(
            failures.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
            vec![7, 9],
            "every failing index of the window must be reported, not only the first"
        );
    }

    #[test]
    fn only_the_mount_point_maps_to_the_ufs_mount_root() {
        for ufs in [
            "s3://bucket",
            "s3://bucket/",
            "s3://bucket/a",
            "s3://bucket/a/",
        ] {
            let info = MountOptions::builder().build().to_info(1, "/mnt", ufs);
            let to_ufs = |cv: &str| info.get_ufs_path(&Path::from_str(cv).unwrap()).unwrap();

            let root = to_ufs("/mnt");
            assert!(
                UfsLoader::is_ufs_mount_root(&info.ufs_path, &root).unwrap(),
                "mount on {ufs}: {root} is its root"
            );
            let child = to_ufs("/mnt/a");
            assert!(
                !UfsLoader::is_ufs_mount_root(&info.ufs_path, &child).unwrap(),
                "mount on {ufs}: {child} is below its root"
            );
        }
    }

    /// A leader whose journal owes two entries on the fs_mode mount `/mnt`:
    /// index 1 creates `/mnt/blocked/child`, which can never succeed because
    /// `blocked` is a regular file on the UFS, and index 2 creates `/mnt/ok`.
    struct ReplayEnv {
        root: PathBuf,
        ufs_root: PathBuf,
        js: JournalSystem,
        loader: JournalLoader,
        rt: Arc<Runtime>,
        ufs: UfsLoader,
    }

    impl ReplayEnv {
        fn new(name: &str) -> FsResult<Self> {
            let root = std::env::temp_dir().join(format!(
                "curvine-ufs-replay-{}-{}",
                name,
                Utils::rand_id()
            ));
            let ufs_root = root.join("ufs");
            fs::create_dir_all(&ufs_root)?;
            fs::write(ufs_root.join("blocked"), b"not a directory")?;

            let conf = ClusterConf {
                testing: true,
                format_master: true,
                master: MasterConf {
                    meta_dir: root.join("meta").to_str().unwrap().into(),
                    ..Default::default()
                },
                journal: JournalConf {
                    journal_dir: root.join("journal").to_str().unwrap().into(),
                    io_threads: 1,
                    worker_threads: 2,
                    ..JournalConf::with_test()
                },
                ..Default::default()
            };
            let js = JournalSystem::from_conf(&conf)?;
            let loader = js.journal_loader();
            let rt = conf.journal.create_runtime();

            let ufs_uri = format!("file://{}", ufs_root.display()).replace('\\', "/");
            let info = MountOptions::builder()
                .write_type(WriteType::FsMode)
                .access_mode(AccessMode::ReadWrite)
                .build()
                .to_info(1, "/mnt", &ufs_uri);
            loader.apply_entry(JournalEntry::Mount(MountEntry {
                op_id: 1,
                rpc_id: 0,
                info,
            }))?;
            loader.apply_entry(mkdir(2, "/mnt", 9_000_001))?;
            loader.apply_entry(mkdir(3, "/mnt/blocked", 9_000_002))?;

            js.append_committed_entry_for_test(raft_entry(
                1,
                mkdir(4, "/mnt/blocked/child", 9_000_003),
            ))?;
            js.append_committed_entry_for_test(raft_entry(2, mkdir(5, "/mnt/ok", 9_000_004)))?;
            // The journal system already runs a replayer with the configured
            // retry interval, which is whole seconds. Retire it before this
            // node leads, so the tests own the only replayer and can give it
            // a short interval without racing a second one.
            loader.ufs_loader().stop();
            rt.block_on(loader.role_change(StateRole::Leader))?;

            let mut ufs = loader.ufs_loader().clone();
            ufs.stopped = Arc::new(AtomicBool::new(false));
            ufs.retry_interval = Duration::from_millis(20);
            ufs.set_leader(true);

            Ok(Self {
                root,
                ufs_root,
                js,
                loader,
                rt,
                ufs,
            })
        }

        fn status(&self) -> UfsReplayStatus {
            self.ufs.control().status().unwrap()
        }

        fn shutdown(self) {
            drop(self.loader);
            drop(self.ufs);
            self.js.shutdown();
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn mkdir(op_id: u64, path: &str, id: i64) -> JournalEntry {
        JournalEntry::Mkdir(MkdirEntry {
            op_id,
            rpc_id: 0,
            path: path.to_string(),
            dir: InodeDir::new(id, 1),
        })
    }

    fn raft_entry(index: u64, op: JournalEntry) -> Entry {
        let mut batch = JournalBatch::new(1);
        batch.push(op);
        Entry {
            index,
            term: 5,
            data: batch.encode().unwrap(),
            ..Default::default()
        }
    }

    fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !ready() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn skip_moves_the_replayer_past_a_permanently_failing_entry() -> FsResult<()> {
        let env = ReplayEnv::new("skip")?;
        let replayer = env.ufs.clone();
        let task = env.rt.spawn(async move { replayer.run().await });

        // Several failures prove the entry is retried in place, not passed.
        wait_for("the blocked entry to keep failing", || {
            env.status().failing.is_some_and(|x| x.failures >= 3)
        });
        let status = env.status();
        assert!(status.is_leader);
        assert_eq!(
            (status.applied, status.ufs_applied, status.pending),
            (2, 0, 2)
        );
        let failing = status.failing.expect("the blocked entry is failing");
        assert_eq!(failing.index, 1);
        assert!(!failing.error.is_empty());
        assert_eq!(
            failing.ops,
            vec![UfsReplayOp {
                kind: "mkdir".to_string(),
                path: "/mnt/blocked/child".to_string(),
                dst: None,
            }]
        );
        assert!(
            !env.ufs_root.join("ok").exists(),
            "replay is strictly ordered: nothing after the failing entry may run"
        );

        env.ufs.control().skip(&[1], false, "test")?;
        wait_for("the replayer to drain past the skipped entry", || {
            env.status().pending == 0
        });

        assert!(
            env.ufs_root.join("ok").is_dir(),
            "the entry after the skipped one must be applied on UFS"
        );
        assert!(
            env.ufs_root.join("blocked").is_file(),
            "the skipped entry's effect must be absent on UFS"
        );
        let status = env.status();
        assert_eq!(status.ufs_applied, 2);
        assert!(status.failing.is_none(), "{:?}", status.failing);
        assert!(status.skip_indexes.is_empty(), "a skip is consumed once");
        assert!(!status.stalled);

        env.ufs.stop();
        env.rt.block_on(task).unwrap();
        env.shutdown();
        Ok(())
    }

    #[test]
    fn skipped_entry_advances_the_watermark_like_a_replayed_one() -> FsResult<()> {
        let env = ReplayEnv::new("skip-watermark")?;
        let entry = raft_entry(1, mkdir(4, "/mnt/blocked/child", 9_000_003));

        assert!(
            env.rt.block_on(env.ufs.replay_entry(&entry)).is_err(),
            "the fixture entry must fail on UFS, or the skip below proves nothing"
        );
        assert_eq!(env.status().ufs_applied, 0);

        env.ufs.control().skip(&[1], true, "test")?;
        let Skip::Done(reached) = env.ufs.skip_entry(&entry)? else {
            panic!("a registered skip must be consumed");
        };
        let reached = reached.expect("a mkdir owes a marker");
        assert_eq!((reached.index, reached.term, reached.op_id), (1, 5, 4));
        let state = env.loader.get_fsm_state();
        assert_eq!(state.ufs_applied, reached);
        assert!(env.ufs_root.join("blocked").is_file());

        env.shutdown();
        Ok(())
    }

    #[test]
    fn skip_rejects_indexes_outside_the_owed_range() -> FsResult<()> {
        let env = ReplayEnv::new("skip-validation")?;
        let control = env.ufs.control();
        let rejected =
            |indexes: &[u64]| control.skip(indexes, true, "test").unwrap_err().to_string();

        assert!(rejected(&[]).contains("no journal index given"));
        assert!(rejected(&vec![1; MAX_SKIP_INDEXES + 1]).contains("at most 64"));
        assert!(rejected(&[0]).contains("index 0 is outside the owed range (0, 2]"));
        assert!(rejected(&[3]).contains("index 3 is outside the owed range (0, 2]"));
        // One bad index rejects the whole request, the good one included.
        assert!(rejected(&[2, 3]).contains("index 3 is outside the owed range (0, 2]"));
        assert!(env.status().skip_indexes.is_empty());

        // An entry the replayer already passed is no longer owed.
        env.ufs.advance(AppliedIndex {
            term: 5,
            index: 1,
            ..Default::default()
        })?;
        assert!(rejected(&[1]).contains("index 1 is outside the owed range (1, 2]"));

        assert_eq!(control.skip(&[2], true, "test")?.status.skip_indexes, [2]);
        assert_eq!(
            control.skip(&[2, 2], true, "test")?.status.skip_indexes,
            [2],
            "registering an index twice is a no-op"
        );

        env.shutdown();
        Ok(())
    }

    // A batch this build cannot decode can never be replayed, so it is the
    // entry a skip exists for; it must not fail on the decode it works around.
    #[test]
    fn skip_passes_an_entry_that_cannot_be_decoded() -> FsResult<()> {
        let env = ReplayEnv::new("skip-undecodable")?;
        let entry = Entry {
            index: 1,
            term: 5,
            data: b"corrupt".to_vec(),
            ..Default::default()
        };

        let replayer = env.ufs.clone();
        let task = env
            .rt
            .spawn(async move { replayer.replay_one(&entry).await });

        wait_for("the undecodable entry to keep failing", || {
            env.status().failing.is_some_and(|x| x.failures >= 2)
        });
        let failing = env.status().failing.expect("the entry is failing");
        assert_eq!(failing.index, 1);
        assert!(
            failing.error.contains("cannot decode journal entry 1"),
            "{}",
            failing.error
        );
        assert!(failing.ops.is_empty(), "{:?}", failing.ops);

        env.ufs.control().skip(&[1], false, "test")?;
        wait_for("the skip to pass the undecodable entry", || {
            env.status().ufs_applied == 1
        });
        let Step::Applied(reached) = env.rt.block_on(task).unwrap() else {
            panic!("the replayer must report the skipped entry as applied");
        };
        // Its ops are unknown, so the marker is journaled unconditionally: the
        // next leader must not meet the same entry again.
        let reached = reached.expect("an undecodable entry owes a marker");
        assert_eq!((reached.index, reached.term), (1, 5));

        let status = env.status();
        assert!(status.failing.is_none(), "{:?}", status.failing);
        assert!(status.skip_indexes.is_empty(), "a skip is consumed once");

        env.shutdown();
        Ok(())
    }

    #[test]
    fn skip_registered_ahead_steps_over_an_entry_without_attempting_it() -> FsResult<()> {
        let env = ReplayEnv::new("skip-ahead")?;
        // Unblock index 1, so the replayer reaches index 2 on its own.
        fs::remove_file(env.ufs_root.join("blocked"))?;
        fs::create_dir(env.ufs_root.join("blocked"))?;
        // Index 2 is not failing, so naming it has to be forced.
        env.ufs.control().skip(&[2], true, "test")?;

        assert!(env.rt.block_on(env.ufs.cycle()));
        assert!(
            env.ufs_root.join("blocked").join("child").is_dir(),
            "an entry that is not registered is replayed as usual"
        );
        let status = env.status();
        assert_eq!(status.ufs_applied, 1);
        assert_eq!(
            status.skip_indexes,
            vec![2],
            "a skip waits for its own entry"
        );

        assert!(env.rt.block_on(env.ufs.cycle()));
        let status = env.status();
        assert_eq!(status.ufs_applied, 2);
        assert!(status.skip_indexes.is_empty());
        assert!(status.failing.is_none(), "{:?}", status.failing);
        assert!(
            !env.ufs_root.join("ok").exists(),
            "creating /mnt/ok would have succeeded, so its absence shows the entry was never tried"
        );

        env.shutdown();
        Ok(())
    }

    #[test]
    fn a_missing_journal_entry_is_named_in_the_status() -> FsResult<()> {
        let env = ReplayEnv::new("gap")?;

        env.ufs.report_gap(2, 3);
        let status = env.status();
        assert!(status.stalled);
        let failing = status.failing.expect("the gap must be explained");
        assert_eq!(failing.index, 3);
        assert!(
            failing.error.contains("journal entry 3 is not on disk"),
            "{}",
            failing.error
        );
        assert!(failing.ops.is_empty());

        env.shutdown();
        Ok(())
    }

    #[test]
    fn skips_do_not_survive_losing_leadership() -> FsResult<()> {
        let env = ReplayEnv::new("skip-demotion")?;
        let control = env.ufs.control();
        let registered = control.skip(&[1, 2], true, "test")?;
        assert_eq!(registered.status.skip_indexes, [1, 2]);

        env.ufs.set_leader(false);
        let status = env.status();
        assert!(!status.is_leader);
        assert!(
            status.skip_indexes.is_empty(),
            "a registration must not outlive the leadership it was made under"
        );
        for refused in [
            control.skip(&[1], true, "test").map(|_| ()),
            control.unskip(&[1], "test").map(|_| ()),
        ] {
            assert!(
                refused.unwrap_err().to_string().contains("not running"),
                "a standby replayer must refuse a request for a registry it dropped"
            );
        }

        // Regaining leadership starts from an empty registry.
        env.ufs.set_leader(true);
        assert!(env.status().skip_indexes.is_empty());

        env.shutdown();
        Ok(())
    }

    // The guard against a mistyped index: an unforced skip names the entry
    // the replayer is failing on, or it is refused.
    #[test]
    fn unforced_skip_takes_only_the_failing_entry() -> FsResult<()> {
        let env = ReplayEnv::new("skip-identity")?;
        let control = env.ufs.control();
        let rejected = |indexes: &[u64]| {
            control
                .skip(indexes, false, "test")
                .unwrap_err()
                .to_string()
        };

        // Both entries are owed, so the range check alone would accept them.
        assert!(rejected(&[1]).contains("not failing on any entry"));

        control.record_failure(1, Instant::now(), "boom".to_string(), Vec::new);
        let err = rejected(&[2]);
        assert!(
            err.contains("index 2 is not the entry the replayer is failing on (1)"),
            "{err}"
        );
        assert!(err.contains("--any"), "{err}");
        // The failing index does not carry a stray one in with it.
        assert!(rejected(&[1, 2]).contains("index 2 is not the entry"));
        assert!(env.status().skip_indexes.is_empty());

        assert_eq!(control.skip(&[1], false, "test")?.status.skip_indexes, [1]);
        // Registering ahead of the replayer stays possible, when it is asked for.
        assert_eq!(
            control.skip(&[2], true, "test")?.status.skip_indexes,
            [1, 2]
        );

        env.shutdown();
        Ok(())
    }

    #[test]
    fn skip_describes_every_entry_it_names() -> FsResult<()> {
        let env = ReplayEnv::new("skip-describe")?;
        let control = env.ufs.control();

        let entries = control.skip(&[2, 1, 2], true, "test")?.entries;
        let mkdir_op = |path: &str| UfsReplayOp {
            kind: "mkdir".to_string(),
            path: path.to_string(),
            dst: None,
        };
        assert_eq!(
            entries,
            vec![
                UfsReplayEntry {
                    index: 1,
                    ops: vec![mkdir_op("/mnt/blocked/child")],
                    error: None,
                },
                UfsReplayEntry {
                    index: 2,
                    ops: vec![mkdir_op("/mnt/ok")],
                    error: None,
                },
            ]
        );

        // An entry that cannot be read or decoded is still answered for, with
        // the reason its operations are unknown.
        env.js.append_committed_entry_for_test(Entry {
            index: 3,
            term: 5,
            data: b"corrupt".to_vec(),
            ..Default::default()
        })?;
        let corrupt = control.describe_index(3);
        assert!(corrupt.ops.is_empty());
        let error = corrupt.error.expect("an undecodable entry has no ops");
        assert!(error.contains("cannot decode journal entry 3"), "{error}");
        let missing = control.describe_index(4);
        assert_eq!(
            missing.error.as_deref(),
            Some("journal entry 4 is not on disk")
        );

        env.shutdown();
        Ok(())
    }

    #[test]
    fn unskip_withdraws_a_registration_the_replayer_has_not_consumed() -> FsResult<()> {
        let env = ReplayEnv::new("unskip")?;
        let control = env.ufs.control();
        control.skip(&[1, 2], true, "test")?;

        let result = control.unskip(&[2, 7], "test")?;
        assert_eq!(result.withdrawn, [2]);
        assert_eq!(result.not_registered, [7], "7 was never registered");
        assert_eq!(result.status.skip_indexes, [1]);

        // Entry 1 is still skipped; entry 2 is replayed because its
        // registration was withdrawn in time.
        assert!(env.rt.block_on(env.ufs.cycle()));
        assert!(env.rt.block_on(env.ufs.cycle()));
        assert_eq!(env.status().ufs_applied, 2);
        assert!(env.ufs_root.join("blocked").is_file());
        assert!(
            env.ufs_root.join("ok").is_dir(),
            "a withdrawn entry must be replayed on UFS"
        );

        // Too late for entry 1: the answer says so and shows the replayer past it.
        let result = control.unskip(&[1], "test")?;
        assert!(result.withdrawn.is_empty());
        assert_eq!(result.not_registered, [1]);
        assert!(result.status.ufs_applied >= 1);

        let rejected = |indexes: &[u64]| control.unskip(indexes, "test").unwrap_err().to_string();
        assert!(rejected(&[]).contains("no journal index given"));
        assert!(rejected(&vec![1; MAX_SKIP_INDEXES + 1]).contains("at most 64"));

        env.shutdown();
        Ok(())
    }

    // A withdrawal that arrives before the replayer consumes the registration
    // wins: the watermark does not move and the entry is attempted again.
    #[test]
    fn withdrawn_skip_leaves_the_entry_owed() -> FsResult<()> {
        let env = ReplayEnv::new("unskip-before-consume")?;
        let control = env.ufs.control();
        let entry = raft_entry(1, mkdir(4, "/mnt/blocked/child", 9_000_003));

        control.skip(&[1], true, "test")?;
        assert_eq!(control.unskip(&[1], "test")?.withdrawn, [1]);
        assert!(
            matches!(env.ufs.skip_entry(&entry)?, Skip::Withdrawn),
            "a withdrawn registration must not be consumed"
        );
        assert_eq!(env.status().ufs_applied, 0);

        // The replayer goes back to retrying it, which is what the operator
        // asked for by withdrawing.
        let replayer = env.ufs.clone();
        let task = env
            .rt
            .spawn(async move { replayer.replay_one(&entry).await });
        wait_for("the entry to be attempted again", || {
            env.status().failing.is_some_and(|x| x.index == 1)
        });
        assert_eq!(env.status().ufs_applied, 0);

        env.ufs.stop();
        assert!(matches!(env.rt.block_on(task).unwrap(), Step::Stop));
        env.shutdown();
        Ok(())
    }

    // A withdrawal restarts the entry's attempts, and the stall announced for
    // the streak that just ended must not silence the one the next streak
    // earns: with a standalone "already logged" flag the gauge would flip back
    // to stalled while the log stayed quiet.
    #[test]
    fn a_restarted_failing_streak_announces_its_stall_again() {
        let mut streak = FailingStreak::default();
        let first = Instant::now();

        let since = streak.failed_at(first);
        assert_eq!(since, first, "the first failure starts the clock");
        assert!(
            !streak.announce(since, STALL_AFTER / 2),
            "a fresh failure is not long-running yet"
        );
        assert!(
            streak.announce(since, STALL_AFTER),
            "the stall is announced"
        );
        assert!(
            !streak.announce(since, STALL_AFTER * 2),
            "one announcement per streak, however long it lasts"
        );

        streak.withdrew();
        let second = first + Duration::from_millis(1);
        assert_eq!(
            streak.failed_at(second),
            second,
            "a withdrawal restarts the clock instead of keeping the old start"
        );
        assert!(
            streak.announce(second, STALL_AFTER),
            "the stall of the streak after a withdrawal is announced again"
        );
        assert!(!streak.announce(second, STALL_AFTER));
    }

    // Retries that only pass the current attempt's time must not shrink the
    // reported age of an already-failing entry.
    #[test]
    fn repeat_failures_keep_the_earliest_instant() -> FsResult<()> {
        let env = ReplayEnv::new("failure-since")?;
        let control = env.ufs.control();
        let old = Instant::now() - Duration::from_secs(5);
        control.record_failure(1, old, "boom".to_string(), Vec::new);
        control.record_failure(1, Instant::now(), "boom".to_string(), Vec::new);
        let status = env.status();
        let failing = status.failing.expect("entry 1 is failing");
        assert_eq!(failing.failures, 2);
        assert!(
            failing.failing_for_ms >= 4_000,
            "the later instant must not replace the earlier one, got {} ms",
            failing.failing_for_ms
        );
        env.shutdown();
        Ok(())
    }

    // A withdrawn skip restarts the windowed entry's attempts too: the failure
    // recorded under the registration must not make the next failure look
    // long-running or flip the stall gauge at once.
    #[test]
    fn a_withdrawn_skip_restarts_the_window_failure_clock() -> FsResult<()> {
        let mut env = ReplayEnv::new("window-withdraw")?;
        env.ufs.window = 2;
        let control = env.ufs.control();

        assert!(env.rt.block_on(env.ufs.cycle_windowed()));
        let first = env.status().failing.expect("entry 1 must be failing");
        assert_eq!(first.index, 1);
        assert!(!env.status().stalled);

        // Simulate a streak that already ran past STALL_AFTER and announced,
        // without waiting a real minute.
        let old = Instant::now() - STALL_AFTER - Duration::from_secs(30);
        {
            let mut failing = control.failing_since.lock().unwrap();
            let failed = failing.as_mut().expect("the window failure is recorded");
            failed.streak.since = Some(old);
            failed.streak.announced = Some(old);
        }
        {
            let mut state = control.state();
            state.failing.as_mut().unwrap().since = old;
        }

        // The operator registers a skip and withdraws it before the replayer
        // consumes it.
        control.skip(&[1], false, "test")?;
        let withdrawn = control.unskip(&[1], "test")?;
        assert_eq!(withdrawn.withdrawn, [1]);
        assert!(
            control.failing_since.lock().unwrap().is_none(),
            "a withdrawn registration must clear the window failure clock and announcement"
        );
        assert!(
            control.state().failing.is_none(),
            "a withdrawn registration must clear the failing status record"
        );

        // Failing again restarts the clock: not reported as long-running and
        // not stalled in the first STALL_AFTER.
        assert!(env.rt.block_on(env.ufs.cycle_windowed()));
        let status = env.status();
        let failing = status.failing.expect("entry 1 is failing again");
        assert_eq!(failing.index, 1);
        assert_eq!(
            failing.failures, 1,
            "the withdrawn registration clears the old failure record"
        );
        assert!(
            failing.failing_for_ms < STALL_AFTER.as_millis() as u64 / 2,
            "failing_for_ms must restart after the withdrawal, got {}",
            failing.failing_for_ms
        );
        assert!(
            !status.stalled,
            "a fresh streak must not flip the stall gauge before STALL_AFTER"
        );
        let announced = control
            .failing_since
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|f| f.streak.announced);
        assert!(
            announced.is_none(),
            "the new streak must not inherit the old announcement"
        );

        env.shutdown();
        Ok(())
    }

    // Consuming a registration and moving the watermark are one step for a
    // concurrent withdrawal: it cannot report "withdrawn" for an entry that is
    // being stepped over, and once it gets in the watermark is already past.
    #[test]
    fn unskip_cannot_interleave_with_a_skip_being_consumed() -> FsResult<()> {
        let env = ReplayEnv::new("unskip-race")?;
        let control = env.ufs.control();
        control.skip(&[1], true, "test")?;

        let (tx, rx) = std::sync::mpsc::channel();
        let consumed = control.consume_skip(1, || {
            let control = control.clone();
            std::thread::spawn(move || {
                let _ = tx.send(control.unskip(&[1], "test"));
            });
            assert!(
                rx.recv_timeout(Duration::from_millis(300)).is_err(),
                "the withdrawal must wait for the consumption to finish"
            );
            env.ufs.advance(AppliedIndex {
                term: 5,
                index: 1,
                ..Default::default()
            })
        })?;
        assert!(consumed);

        let result = rx.recv_timeout(Duration::from_secs(30)).unwrap()?;
        assert!(result.withdrawn.is_empty(), "{:?}", result.withdrawn);
        assert_eq!(result.not_registered, [1]);
        assert_eq!(
            result.status.ufs_applied, 1,
            "a withdrawal that came too late sees the replayer past the entry"
        );

        env.shutdown();
        Ok(())
    }

    #[test]
    fn export_request_id_is_deterministic_for_the_same_paths() {
        let first = export_request_id("/mnt/db/t1/log", "s3://bucket/db/t1/log");
        let second = export_request_id("/mnt/db/t1/log", "s3://bucket/db/t1/log");

        assert_eq!(first, second);
        assert_eq!(
            first,
            TransferCommand::default_client_request_id(
                TransferKind::Export,
                "/mnt/db/t1/log",
                "s3://bucket/db/t1/log"
            )
        );
        assert!(first.starts_with("job_"));
    }

    #[test]
    fn export_request_id_changes_with_either_path_or_the_kind() {
        let base = export_request_id("/mnt/db/t1/log", "s3://bucket/db/t1/log");

        assert_ne!(
            base,
            export_request_id("/mnt/db/t1/other", "s3://bucket/db/t1/log")
        );
        assert_ne!(
            base,
            export_request_id("/mnt/db/t1/log", "s3://bucket/db/t1/other")
        );
        assert_ne!(
            base,
            TransferCommand::default_client_request_id(
                TransferKind::Load,
                "/mnt/db/t1/log",
                "s3://bucket/db/t1/log"
            )
        );
    }
}
