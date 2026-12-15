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
use curvine_model::{TransferCommand, TransferKind, TransferState, SOURCE_NOT_FOUND_MARKER};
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
use std::sync::{Arc, Mutex};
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
    /// Independent entries applied concurrently; `1` is the historical
    /// one-entry-per-cycle behaviour.
    window: usize,
    /// Entries beyond the watermark that already applied, waiting for an
    /// earlier index to finish: index -> the marker that entry would publish.
    /// Bounded by the window policy (never planned past a persistent hole).
    completed: Arc<Mutex<BTreeMap<u64, (AppliedIndex, bool)>>>,
    /// Lowest index currently failing in the windowed path and since when, so
    /// the stall gauge and its log fire once, exactly like `replay_one`. The
    /// other failing indices of the window are counted and logged per attempt.
    failing_since: Arc<Mutex<Option<(u64, Instant)>>>,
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

/// Why a window stopped before the entries the planner could read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WindowCut {
    Barrier,
    Key,
    Window,
}

impl WindowCut {
    fn as_str(self) -> &'static str {
        match self {
            WindowCut::Barrier => "barrier",
            WindowCut::Key => "key",
            WindowCut::Window => "window",
        }
    }
}

/// The reason `window_len` cut this window short, or `None` when the window
/// took everything the planner read (exhausted range, a hole ahead, or the
/// completed-ahead cap).
fn window_cut(
    plans: &[EntryPlan],
    take: usize,
    window: usize,
    more_owed: bool,
) -> Option<WindowCut> {
    let cap = window.max(1);
    if take < plans.len() {
        if take == 1 && plans[0].barrier {
            return Some(WindowCut::Barrier);
        }
        if take >= cap {
            return Some(WindowCut::Window);
        }
        return Some(if plans[take].barrier {
            WindowCut::Barrier
        } else {
            WindowCut::Key
        });
    }
    if !more_owed {
        return None;
    }
    if plans.last().is_some_and(|plan| plan.barrier) {
        return Some(WindowCut::Barrier);
    }
    if plans.len() >= cap {
        return Some(WindowCut::Window);
    }
    None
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

/// Builds the transfer client the journal write-back dispatches through.
///
/// A configured standalone `transfer.endpoints` is used as-is. Otherwise transfer
/// runs inside this master, and the loopback is pinned to this master's own RPC
/// endpoint rather than the whole master set: only the leader replays UFS effects
/// and only the leader's embedded transfer scheduler runs, so a submit that
/// landed on a follower would sit in that follower's in-memory store forever.
pub(crate) fn export_transfer_client(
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
            is_leader: Arc::new(AtomicBool::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
            log_store,
            journal_writer,
            fsm_state,
            retry_interval: Duration::from_secs(conf.retry_interval_secs),
            metrics: Master::get_metrics()?,
            window,
            completed: Arc::new(Mutex::new(BTreeMap::new())),
            failing_since: Arc::new(Mutex::new(None)),
        })
    }

    /// Publish local leadership. UFS is a single writer shared by the whole
    /// cluster, so the worker only replays while this node leads.
    pub fn set_leader(&self, is_leader: bool) {
        self.is_leader.store(is_leader, Ordering::Release);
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

    fn note_window_blocked(&self, reason: WindowCut) {
        self.metrics
            .ufs_replay_window_blocked
            .with_label_values(&[reason.as_str()])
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
                return self.sleep_or_stop().await;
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
        self.metrics.ufs_replay_inflight.set(0);
        if let Ok(mut completed) = self.completed.lock() {
            completed.clear();
        }
        if let Ok(mut failing) = self.failing_since.lock() {
            *failing = None;
        }
    }

    async fn cycle_windowed(&self) -> bool {
        if !self.is_leader.load(Ordering::Acquire) {
            self.clear_progress();
            self.clear_window_state();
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

            let mut scanned = match self.log_store.scan_entries(next, next + 1) {
                Ok(entries) => entries,
                Err(e) => {
                    self.note_replay_failure();
                    warn!(
                        "ufs replay: scanning journal entry {} failed, retrying: {}",
                        next, e
                    );
                    return self.sleep_or_stop().await;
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
        if let Some(cut) = window_cut(&plans, take, self.window, next <= to) {
            self.note_window_blocked(cut);
        }
        let batch: Vec<Entry> = entries.into_iter().take(take).collect();

        if batch.is_empty() {
            // Only applied-ahead entries owe anything: let the marker catch up
            // if the contiguous prefix allows it.
            if self.advance_window(from).is_none() {
                return self.idle().await;
            }
            return true;
        }

        self.metrics.ufs_replay_inflight.set(batch.len() as i64);
        let results =
            futures::future::join_all(batch.iter().map(|entry| self.apply_entry_ufs(entry))).await;
        self.metrics.ufs_replay_inflight.set(0);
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
            // lowest one pins the watermark and the stall gauge.
            for (failed, message) in &failures {
                self.note_replay_failure();
                warn!(
                    "ufs replay failed at index {}, retrying in {:?}: {}",
                    failed, self.retry_interval, message
                );
            }
            self.note_window_stall(*index);
            return self.sleep_or_stop().await;
        }

        if advanced.is_some() {
            self.clear_stall();
            if let Ok(mut failing) = self.failing_since.lock() {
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
        let mut logged = false;
        if let Ok(mut failing) = self.failing_since.lock() {
            let since = match *failing {
                Some((failed_index, since)) if failed_index == index => since,
                _ => Instant::now(),
            };
            *failing = Some((index, since));
            if since.elapsed() >= STALL_AFTER {
                self.publish_ufs(UFS_STALLED, 1);
                logged = true;
            }
        }
        if logged {
            error!(
                "ufs replay: entry {} has been failing for at least {:?} with \
                 ufs_replay_window={}; the UFS backlog cannot drain and journal \
                 compaction stays pinned at ufs_applied",
                index, STALL_AFTER, self.window
            );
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
        self.publish_ufs(UFS_STALLED, 0);
    }

    fn report_gap(&self, from: u64, next: u64) {
        if self.enter_stall() {
            error!(
                "ufs replay: metadata invariant broken, ufs replay is stuck at index {}, \
                 but journal entry {} is not on disk; the UFS backlog cannot drain while \
                 compaction stays pinned at ufs_applied",
                from, next
            );
        }
    }

    fn enter_stall(&self) -> bool {
        let stalled = self.metrics.journal_ufs.with_label_values(&[UFS_STALLED]);
        if stalled.get() == 1 {
            return false;
        }
        stalled.set(1);
        true
    }

    fn clear_stall(&self) {
        self.publish_ufs(UFS_STALLED, 0);
    }

    /// One marker per replayed entry: a follower only needs the latest
    /// watermark to resume from. Losing a marker is harmless because a follower
    /// that promotes replays the unmarked suffix, which is idempotent.
    fn record_watermark(&self, reached: Option<AppliedIndex>) {
        if !self.is_leader.load(Ordering::Acquire) {
            return;
        }
        let Some(applied) = reached else {
            return;
        };
        match self
            .journal_writer
            .log_ufs_applied(applied.op_id, applied.term, applied.index)
        {
            Ok(_) => self.metrics.ufs_replay_marker_writes_total.inc(),
            Err(e) => warn!(
                "ufs replay: recording watermark {} failed, continuing: {}",
                applied.index, e
            ),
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
    /// is still noticed promptly.
    async fn sleep_or_stop(&self) -> bool {
        let mut left = self.retry_interval;
        while !left.is_zero() {
            let step = left.min(POLL_INTERVAL);
            tokio::time::sleep(step).await;
            if self.stopped.load(Ordering::Acquire) {
                return false;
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
        let mut failing_since: Option<Instant> = None;
        let mut stall_logged = false;

        loop {
            if !self.is_leader.load(Ordering::Acquire) {
                return Step::Paused;
            }
            if self.stopped.load(Ordering::Acquire) {
                return Step::Stop;
            }

            match self.replay_entry(entry).await {
                Ok(reached) => {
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

                    let since = *failing_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= STALL_AFTER {
                        self.publish_ufs(UFS_STALLED, 1);
                        if !stall_logged {
                            stall_logged = true;
                            error!(
                                "ufs replay: entry {} has been failing for {:?}, the UFS \
                                 backlog cannot drain and journal compaction stays pinned at \
                                 ufs_applied: {}",
                                entry.index,
                                since.elapsed(),
                                e
                            );
                        }
                    }
                    warn!(
                        "ufs replay failed at index {}, retrying in {:?}: {}",
                        entry.index, self.retry_interval, e
                    );
                    if !self.sleep_or_stop().await {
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

    /// Decode one journal entry into the UFS operations it owes and the
    /// watermark marker it would publish. Shared by the sequential and the
    /// windowed replayer, so both agree on what an entry does.
    fn decode_ufs_ops(entry: &Entry) -> CommonResult<(AppliedIndex, Vec<JournalEntry>)> {
        let mut applied = Self::build_applied(entry);
        if entry.get_entry_type() != EntryType::EntryNormal || entry.data.is_empty() {
            return Ok((applied, Vec::new()));
        }

        let batch = JournalBatch::decode(&entry.data)?;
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
    use curvine_model::MountOptions;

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

    #[test]
    fn window_cut_reports_why_the_window_stopped() {
        // A barrier in the middle of the planned entries cuts before it.
        assert_eq!(
            window_cut(
                &[plan(&["a"], false), plan(&["b"], false), plan(&[], true)],
                2,
                8,
                true
            ),
            Some(WindowCut::Barrier)
        );
        // A leading barrier runs alone; the entries behind it were read but
        // could not join.
        assert_eq!(
            window_cut(&[plan(&[], true), plan(&["a"], false)], 1, 8, true),
            Some(WindowCut::Barrier)
        );
        // The cycle breaks right after pushing a barrier, leaving entries owed
        // behind it.
        assert_eq!(
            window_cut(&[plan(&[], true)], 1, 8, true),
            Some(WindowCut::Barrier)
        );
        // An entry sharing a key with an earlier one stops the window.
        assert_eq!(
            window_cut(&[plan(&["a"], false), plan(&["a"], false)], 1, 8, true),
            Some(WindowCut::Key)
        );
        // The window is full while entries are still owed.
        assert_eq!(
            window_cut(&[plan(&["a"], false), plan(&["b"], false)], 2, 2, true),
            Some(WindowCut::Window)
        );
        // Planned entries beyond the cap were never examined: the window is
        // the binding reason.
        assert_eq!(
            window_cut(
                &[
                    plan(&["a"], false),
                    plan(&["b"], false),
                    plan(&["c"], false)
                ],
                2,
                2,
                true
            ),
            Some(WindowCut::Window)
        );
        assert_eq!(
            window_cut(&[plan(&["a"], false), plan(&["b"], false)], 2, 8, false),
            None
        );
        // A hole or the completed-ahead cap ended the scan, not the cut.
        assert_eq!(
            window_cut(&[plan(&["a"], false), plan(&["b"], false)], 2, 8, true),
            None
        );
        assert_eq!(window_cut(&[], 0, 8, true), None);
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
