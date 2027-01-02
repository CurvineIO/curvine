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

#![allow(unused_variables, unused)]

use super::fuse_mnt::describe_fuse_fd_error;
use crate::fs::operator::FuseOperator;
use crate::fs::FileSystem;
use crate::fuse_metrics::{
    FuseMetrics, ShutdownCause, ShutdownOnce, StateStageTimer, SESSION_INIT_ERROR,
    SESSION_INIT_SUCCESS, STATE_STAGE_MOUNT_FDS, STATE_STATUS_ERROR, STATE_STATUS_SUCCESS,
};
use crate::raw::fuse_abi::*;
use crate::session::channel::{FuseChannel, FuseReceiver, FuseSender};
use crate::session::FuseRequest;
use crate::session::{FuseMnt, FuseResponse};
use crate::{err_fuse, FuseError, FuseResult};
use curvine_config::{ClusterConf, FuseConf};
use curvine_core_error::CommonResult;
use curvine_fs_api::{StateReader, StateWriter};
use curvine_io::IOResult;
use curvine_runtime::common::CommonUtils;
use curvine_runtime::common::{ByteUnit, TimeSpent, Utils};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_sys as sys;
use curvine_sys::version::git_info;
use curvine_sys::{RawIO, SignalGuard, SignalKind};
use libc::{EAGAIN, EINTR, ENODEV, ENOENT};
use log::{debug, error, info, warn};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

/// Drive the worker set until every worker has been joined.
///
/// Cancellation ownership stays here: on the first real worker failure (or on
/// the persistent force signal) every worker is aborted and then joined before
/// this function returns, so no task is left detached while the caller releases
/// the mounts.
async fn supervise_workers(
    mut workers: JoinSet<FuseResult<()>>,
    mut force_rx: watch::Receiver<bool>,
) -> CommonResult<()> {
    let mut force_open = true;
    let mut first_error: Option<curvine_core_error::CommonError> = None;

    loop {
        tokio::select! {
            biased;

            changed = force_rx.changed(), if force_open => {
                match changed {
                    Ok(()) if *force_rx.borrow() => {
                        workers.abort_all();
                        // Drain every worker and keep a real failure: an `Err`
                        // returned by a worker (or an error recorded before the
                        // force signal) must not be replaced by the synthetic
                        // "force-cancelled" message. A plain abort only yields
                        // `JoinError`s, which are not a root cause.
                        let mut worker_error: Option<curvine_core_error::CommonError> = None;
                        let mut panic_error: Option<curvine_core_error::CommonError> = None;
                        while let Some(joined) = workers.join_next().await {
                            match joined {
                                Ok(Ok(())) => {}
                                Ok(Err(err)) => {
                                    if worker_error.is_none() {
                                        worker_error = Some(err.into());
                                    }
                                }
                                Err(err) => {
                                    // A cancelled task is the expected outcome of
                                    // `abort_all`; only a panic is a real cause.
                                    if err.is_panic() && panic_error.is_none() {
                                        panic_error = Some(err.into());
                                    }
                                }
                            }
                        }
                        return match worker_error.or(first_error).or(panic_error) {
                            Some(err) => Err(err),
                            None => curvine_core_error::err_box!("fuse workers force-cancelled"),
                        };
                    }
                    Ok(()) => {}
                    // Every sender is gone: stop polling this branch instead of
                    // spinning on an immediately-ready error.
                    Err(_) => force_open = false,
                }
            }

            joined = workers.join_next() => {
                match joined {
                    None => {
                        return match first_error {
                            Some(err) => Err(err),
                            None => Ok(()),
                        }
                    }
                    Some(Ok(Ok(()))) => {}
                    Some(Ok(Err(err))) => {
                        if first_error.is_none() {
                            first_error = Some(err.into());
                        }
                        workers.abort_all();
                    }
                    Some(Err(join_err)) => {
                        if first_error.is_none() {
                            first_error = Some(join_err.into());
                        }
                        workers.abort_all();
                    }
                }
            }
        }
    }
}

/// How a bounded teardown of the worker set ended.
#[derive(Debug)]
pub(crate) enum DrainOutcome {
    /// `run_all` finished within the graceful window.
    Completed(CommonResult<()>),
    /// `run_all` stalled and the persistent force signal fired. The worker
    /// result keeps the real failure when a worker reported one while being
    /// cancelled, so the root cause is not replaced by the teardown verdict.
    Forced(CommonResult<()>),
}

/// Graceful window first, then a persistent force signal; resources are only
/// released by the caller once `run_all` has joined every worker.
///
/// Shared by every exit arm of `run()` (fd-watcher verdict, SIGTERM, SIGUSR1):
/// a worker that ignores the graceful shutdown request must never turn a
/// session exit into an unbounded wait (#2718).
async fn drain_run_all(
    run_all: &mut tokio::task::JoinHandle<CommonResult<()>>,
    force_tx: &watch::Sender<bool>,
    cause: &str,
    grace: Duration,
    warn_interval: Duration,
) -> DrainOutcome {
    match tokio::time::timeout(grace, &mut *run_all).await {
        Ok(joined) => return DrainOutcome::Completed(flatten_run_all_result(joined)),
        Err(_) => warn!(
            "fuse session did not drain within {:?} after {}; forcing worker cancellation",
            grace, cause
        ),
    }

    let _ = force_tx.send(true);

    loop {
        tokio::select! {
            joined = &mut *run_all => {
                return DrainOutcome::Forced(flatten_run_all_result(joined));
            }
            _ = tokio::time::sleep(warn_interval) => {
                warn!("fuse workers are still draining after a forced cancel; keeping mounts alive");
            }
        }
    }
}

pub struct FuseSession<T> {
    rt: Arc<Runtime>,
    fs: Arc<T>,
    mnts: Vec<FuseMnt>,
    channels: Vec<FuseChannel<T>>,
    shutdown_tx: watch::Sender<bool>,
    conf: FuseConf,
}

/// closes out a `run()` invocation on EVERY exit path — normal completion,
/// signal arms, and the SIGUSR1 run-all/persist error returns.
/// No await/join/panic-prone work in Drop.
struct RunCleanupGuard {
    watcher: Option<tokio::task::JoinHandle<()>>,
    enabled: bool,
}

impl RunCleanupGuard {
    /// Stop the watcher before the mounts are released: it polls the mount's raw
    /// fds, which must not outlive the mount.
    async fn stop(&mut self) {
        if let Some(handle) = self.watcher.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for RunCleanupGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.watcher.take() {
            handle.abort();
        }
        close_out_health(self.enabled, |healthy| {
            FuseMetrics::with(|m| m.set_kernel_fd_health(healthy))
        });
    }
}

fn close_out_health<F: FnOnce(bool)>(enabled: bool, set_health: F) {
    if enabled {
        set_health(false);
    }
}

/// Flatten the spawned `run_all` join result and its inner task result.
fn flatten_run_all_result(
    result: Result<CommonResult<()>, tokio::task::JoinError>,
) -> CommonResult<()> {
    match result {
        Ok(inner) => inner,
        Err(err) => Err(err.into()),
    }
}

/// How long a session may take to drain after a shutdown trigger (fd watcher
/// verdict, SIGTERM, SIGUSR1) before its workers are force-cancelled.
const TEARDOWN_GRACE: Duration = Duration::from_secs(10);

/// How often a forced teardown logs that workers are still draining. Resources
/// are kept alive until they are joined; the supervisor decides when to kill.
const FORCE_WARN_INTERVAL: Duration = Duration::from_secs(5);

/// A fatal condition reported by the FUSE fd watcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DeviceLostEvent {
    /// Watched fd, or `-1` when `poll(2)` itself failed or the watcher vanished.
    pub fd: RawIO,
    /// `revents` that made the fd unhealthy (0 when poll failed).
    pub revents: i16,
    /// `errno` from `poll(2)`, when it returned -1.
    pub errno: Option<i32>,
    /// The watcher task ended without reporting a device event.
    gone: bool,
}

impl DeviceLostEvent {
    /// The watcher is gone; treat it as an internal failure rather than
    /// "no device problem".
    fn watcher_gone() -> Self {
        Self {
            fd: -1,
            revents: 0,
            errno: None,
            gone: true,
        }
    }

    fn describe(&self) -> String {
        if self.gone {
            return "fd watcher exited without a verdict".to_string();
        }
        match self.errno {
            Some(errno) => format!("poll on the FUSE fd failed (errno={})", errno),
            None => format!("fuse fd {} reported revents={:#x}", self.fd, self.revents),
        }
    }
}

/// Map a bounded teardown outcome to what `run()` reports: a `Completed`
/// teardown keeps the worker result as-is (a clean `umount` also fires the
/// fd watcher, so winding down on its own is still success), a `Forced` one
/// names the trigger and keeps the most actionable cause.
fn teardown_exit_result(outcome: DrainOutcome, cause: &str) -> CommonResult<()> {
    match outcome {
        DrainOutcome::Completed(result) => result,
        DrainOutcome::Forced(worker_result) => forced_exit_result(worker_result, cause),
    }
}

/// Decide what `run()` reports when a teardown ended forced.
fn forced_exit_result(worker_result: CommonResult<()>, cause: &str) -> CommonResult<()> {
    match worker_result {
        Err(err) => curvine_core_error::err_box!("{}: {}", cause, err),
        Ok(()) => curvine_core_error::err_box!(
            "{}; session did not shut down within {:?} and workers were force-cancelled",
            cause,
            TEARDOWN_GRACE
        ),
    }
}

/// Body of the SIGTERM arm: record the cause, ask the workers to stop, then
/// tear down within a bounded window.
///
/// Kept as a seam so tests exercise the arm wiring (record cause -> broadcast
/// shutdown -> bounded drain -> verdict) rather than only the error formatter.
async fn terminate_session(
    run_all: &mut tokio::task::JoinHandle<CommonResult<()>>,
    force_tx: &watch::Sender<bool>,
    shutdown_tx: &watch::Sender<bool>,
    shutdown_once: &ShutdownOnce,
    grace: Duration,
    warn_interval: Duration,
) -> CommonResult<()> {
    let _ = shutdown_once.record(ShutdownCause::TermSignal);
    let _ = shutdown_tx.send(true);
    // Same bounded teardown as the device-lost path: a worker that ignores the
    // graceful request must not hang SIGTERM (#2718). A real worker failure
    // during shutdown still fails the session.
    let outcome = drain_run_all(
        run_all,
        force_tx,
        "the termination signal",
        grace,
        warn_interval,
    )
    .await;
    teardown_exit_result(outcome, "fuse received the termination signal")
}

/// Body of the SIGUSR1 arm: record the intent, ask the workers to stop, and
/// make the persist decision explicit in every branch.
///
/// `persist` is a future built from the mount state by the caller; it is only
/// awaited on a clean drain, never after a forced teardown. Kept as a seam for
/// the same reason as [`terminate_session`]: the branch wiring is what has to
/// be tested, not just the error text.
async fn persist_session<P>(
    run_all: &mut tokio::task::JoinHandle<CommonResult<()>>,
    force_tx: &watch::Sender<bool>,
    shutdown_tx: &watch::Sender<bool>,
    shutdown_once: &ShutdownOnce,
    persist: P,
    grace: Duration,
    warn_interval: Duration,
) -> CommonResult<()>
where
    P: std::future::Future<Output = CommonResult<()>>,
{
    persist_session_with_quit(
        run_all,
        force_tx,
        shutdown_tx,
        shutdown_once,
        std::future::pending::<sys::SysResult<SignalKind>>(),
        persist,
        grace,
        warn_interval,
    )
    .await
}

enum PersistStartRace {
    Quit(sys::SysResult<SignalKind>),
    Drained(DrainOutcome),
}

enum PersistRace {
    Quit(sys::SysResult<SignalKind>),
    Persisted(CommonResult<()>),
}

fn log_quit_during_reload(signal_result: &sys::SysResult<SignalKind>, phase: &str) {
    match signal_result {
        Ok(kind) => warn!(
            "received termination signal {} during SIGUSR1 {}; aborting the reload handoff",
            kind, phase
        ),
        Err(e) => error!(
            "quit signal stream failed during SIGUSR1 {}: {:?}; aborting the reload handoff",
            phase, e
        ),
    }
}

/// SIGUSR1 with a termination signal raced against both the drain and the
/// persist. A termination that arrives while the old process is draining or
/// persisting must not be queued behind a successor spawn, otherwise SIGTERM
/// would leave an orphan mount process behind (T-HR-06).
#[allow(clippy::too_many_arguments)]
async fn persist_session_with_quit<Q, P>(
    run_all: &mut tokio::task::JoinHandle<CommonResult<()>>,
    force_tx: &watch::Sender<bool>,
    shutdown_tx: &watch::Sender<bool>,
    shutdown_once: &ShutdownOnce,
    quit: Q,
    persist: P,
    grace: Duration,
    warn_interval: Duration,
) -> CommonResult<()>
where
    Q: std::future::Future<Output = sys::SysResult<SignalKind>>,
    P: std::future::Future<Output = CommonResult<()>>,
{
    let _ = shutdown_once.record(ShutdownCause::User1Persist);
    let _ = shutdown_tx.send(true);

    let mut quit = Box::pin(quit);
    let start = tokio::select! {
        biased;
        quit_result = &mut quit => PersistStartRace::Quit(quit_result),
        outcome = drain_run_all(run_all, force_tx, "the user signal", grace, warn_interval) => {
            PersistStartRace::Drained(outcome)
        }
    };

    let outcome = match start {
        PersistStartRace::Quit(signal_result) => {
            log_quit_during_reload(&signal_result, "drain");
            let _ = shutdown_once.record(ShutdownCause::TermSignal);
            return terminate_session(
                run_all,
                force_tx,
                shutdown_tx,
                shutdown_once,
                grace,
                warn_interval,
            )
            .await;
        }
        PersistStartRace::Drained(outcome) => outcome,
    };

    // Same bounded teardown as the device-lost path (#2718).
    match outcome {
        DrainOutcome::Completed(Err(err)) => {
            error!(
                "run_all failed during SIGUSR1 shutdown; refusing to persist state: {:?}",
                err
            );
            Err(err)
        }
        // `persist` errors also flow out through `run_result` so the common
        // unmount path below always runs.
        DrainOutcome::Completed(Ok(())) => {
            let outcome = tokio::select! {
                biased;
                quit_result = &mut quit => PersistRace::Quit(quit_result),
                result = persist => PersistRace::Persisted(result),
            };

            match outcome {
                PersistRace::Quit(signal_result) => {
                    log_quit_during_reload(&signal_result, "state persist");
                    let _ = shutdown_once.record(ShutdownCause::TermSignal);
                    // Dropping the persist future released MountHandoff and the
                    // state-file cleanup guard; workers already drained cleanly.
                    Ok(())
                }
                PersistRace::Persisted(result) => result,
            }
        }
        DrainOutcome::Forced(worker_result) => {
            // `Forced` is only reached after `supervise_workers` aborted and
            // joined every worker, so nothing is mutating state here. What
            // makes this snapshot unsafe is that an aborted request may have
            // left handles it never released, so the persisted handle map would
            // be an interrupted-request view. Skip it and say so.
            error!("SIGUSR1 teardown was forced; skipping state persist");
            forced_exit_result(worker_result, "fuse received the user signal")
        }
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
enum FdWatcherPollResult {
    Healthy,
    Interrupted,
    UnhealthyEvent { fd: RawIO, revents: i16 },
    PollError { errno: Option<i32> },
}

#[cfg(target_os = "linux")]
fn classify_fd_watcher_poll(
    result: libc::c_int,
    pfds: &[libc::pollfd],
    errno: Option<i32>,
) -> FdWatcherPollResult {
    if result < 0 {
        return if errno == Some(libc::EINTR) {
            FdWatcherPollResult::Interrupted
        } else {
            FdWatcherPollResult::PollError { errno }
        };
    }

    if result == 0 {
        return FdWatcherPollResult::Healthy;
    }

    let fatal_events = (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) as i16;
    pfds.iter()
        .find(|pfd| pfd.revents & fatal_events != 0)
        .map_or(FdWatcherPollResult::Healthy, |pfd| {
            FdWatcherPollResult::UnhealthyEvent {
                fd: pfd.fd,
                revents: pfd.revents,
            }
        })
}

/// Reload env var carrying the state file path to the hot-reload successor.
pub const STATE_PATH: &str = "CURVINE_FUSE_STATE_PATH";

/// Reload env var carrying the outgoing process's client name. The successor
/// adopts it so file locks and writer sessions registered with the master
/// under that name keep matching after the reload (#2693). Sibling of
/// [`STATE_PATH`]: only set for a reload child, and only honored when
/// `STATE_PATH` is also present.
pub const STATE_CLIENT_NAME: &str = "CURVINE_FUSE_STATE_CLIENT_NAME";

/// The client name a reload successor should adopt, read from the reload env
/// handoff. `None` unless this process is a reload child (STATE_PATH set)
/// whose predecessor published its client name.
pub fn reload_client_name() -> Option<String> {
    reload_client_name_from(
        std::env::var(STATE_PATH).ok(),
        std::env::var(STATE_CLIENT_NAME).ok(),
    )
}

fn reload_client_name_from(
    state_path: Option<String>,
    client_name: Option<String>,
) -> Option<String> {
    // Only a genuine reload child adopts the forwarded name: STATE_PATH
    // without STATE_CLIENT_NAME is a pre-#2693 successor (or a manual restore),
    // and STATE_CLIENT_NAME without STATE_PATH must not leak a stale identity
    // into a fresh mount.
    state_path?;
    let name = client_name?.trim().to_string();
    (!name.is_empty()).then_some(name)
}

/// The reload handoff env built by the persist path and passed to the
/// successor: the state file path plus this mount's own client name, so the
/// successor adopts the same master-side identity and keeps owning the locks
/// and writers registered under it (#2693). `client_name` comes from
/// [`FileSystem::client_name`], i.e. the mount's current name — the one a
/// previous reload adopted — so chained reloads forward generation N
/// correctly.
fn reload_env(state_path: String, client_name: Option<String>) -> HashMap<String, String> {
    let mut env = HashMap::new();
    env.insert(STATE_PATH.to_owned(), state_path);
    if let Some(client_name) = client_name {
        env.insert(STATE_CLIENT_NAME.to_owned(), client_name);
    }
    env
}

impl<T: FileSystem> FuseSession<T> {
    pub async fn new(rt: Arc<Runtime>, fs: T, conf: FuseConf) -> FuseResult<Self> {
        let enabled = conf.metrics_enabled;
        let result = Self::new_inner(rt, fs, conf).await;
        if enabled {
            let res = if result.is_ok() {
                SESSION_INIT_SUCCESS
            } else {
                SESSION_INIT_ERROR
            };
            FuseMetrics::with(|m| m.record_session_init(res));
            if result.is_ok() {
                // Set health only after the session is fully built.
                FuseMetrics::with(|m| m.set_kernel_fd_health(true));
            }
        }
        result
    }

    async fn new_inner(rt: Arc<Runtime>, fs: T, conf: FuseConf) -> FuseResult<Self> {
        let mnts = Self::setup_mnts(&conf, &fs).await?;

        if let Some(kb) = conf.max_readahead_kb {
            for mnt in &mnts {
                crate::session::bdi::apply_max_readahead_kb(&mnt.path, kb);
            }
        }

        let fs = Arc::new(fs);
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);

        let mut channels = vec![];
        for mnt in &mnts {
            let channel = FuseChannel::new(fs.clone(), rt.clone(), mnt, &conf)?;
            channels.push(channel);
        }

        info!(
            "Create fuse session, git version: {}, mnt number: {}, loop task number: {},\
         io threads: {}, worker threads: {}, fuse channel size: {}",
            git_info().commit,
            conf.mnt_number,
            channels[0].senders.len(),
            rt.io_threads(),
            rt.worker_threads(),
            conf.fuse_channel_size,
        );

        let session = Self {
            rt,
            fs,
            mnts,
            channels,
            shutdown_tx,
            conf,
        };
        Ok(session)
    }

    pub fn state_file(&self) -> String {
        // A random suffix keeps the name unpredictable in a shared state_dir
        // such as the default temp directory.
        let pid = std::process::id();
        format!(
            "{}/curvine_fuse_state_{}_{:016x}.data",
            self.conf.state_dir,
            pid,
            Utils::rand_id()
        )
    }

    /// Drives the session until it ends, installing the signal handlers here.
    ///
    /// Kept for callers outside this crate. A stream installed at this point
    /// cannot catch a signal that arrived during their own startup work, so
    /// callers that do such work should install a guard first and call
    /// [`Self::run_with_signals`] instead (#2715).
    pub async fn run(&mut self) -> CommonResult<()> {
        self.run_with_signals(SignalGuard::install()?).await
    }

    /// Drives the session until it ends, on the signal receivers of `signals`.
    ///
    /// `signals` must come from [`SignalGuard::install`] called before the
    /// startup work that precedes this method (see `run_mount`): its receivers
    /// already catch their signals, so one that arrives during the master
    /// handshake or a hot-restart restore is queued here instead of killing the
    /// process and leaving a dead mount behind (#2715).
    pub async fn run_with_signals(&mut self, signals: SignalGuard) -> CommonResult<()> {
        info!("fuse session started running");
        let channels = std::mem::take(&mut self.channels);
        let mnts = std::mem::take(&mut self.mnts);
        let enabled = self.conf.metrics_enabled;

        // One ShutdownOnce records the first shutdown cause; metrics stay a
        // single increment per session.
        let shutdown_once = ShutdownOnce::new(enabled);

        // The receivers behind these futures were created before any startup
        // work began (mount_run hands in an installed SignalGuard), so a
        // signal that arrived while the master handshake or the restore was
        // still running is already queued and handled here instead of having
        // killed the process (#2715).
        let (mut quit_signals, mut user1_signal) = signals.split();

        #[cfg(target_os = "linux")]
        let (device_lost_tx, device_lost_rx) = oneshot::channel::<DeviceLostEvent>();
        #[cfg(target_os = "linux")]
        let watcher = {
            let watch_fds: Vec<RawIO> = mnts.iter().map(|m| m.fd).collect();
            Some(self.spawn_fd_watcher(&watch_fds, shutdown_once.clone(), enabled, device_lost_tx))
        };
        #[cfg(not(target_os = "linux"))]
        let watcher: Option<tokio::task::JoinHandle<()>> = None;
        let mut cleanup = RunCleanupGuard { watcher, enabled };

        // `shutdown_rx` asks workers to stop accepting work; `force_rx` is the
        // persistent "cancel now" state set once the graceful window expires.
        let (force_tx, force_rx) = watch::channel(false);
        let mut run_all_handle = tokio::spawn(Self::run_all(
            channels,
            self.shutdown_tx.subscribe(),
            force_rx,
        ));

        // On Linux the watcher verdict drives the exit path; elsewhere the arm
        // never resolves so `select!` keeps one shape on every platform.
        #[cfg(target_os = "linux")]
        let device_lost = async move { device_lost_rx.await.ok() };
        #[cfg(not(target_os = "linux"))]
        let device_lost = std::future::pending::<Option<DeviceLostEvent>>();

        // Biased on purpose: when several arms are ready, the earlier one wins.
        // A quit signal queued during startup must outrank the reload arm, or a
        // stop request is dropped while the successor reloads and keeps the
        // mount alive.
        let run_result: CommonResult<()> = tokio::select! {
            biased;

            res = &mut run_all_handle => {
                match res {
                    Ok(Ok(())) => {
                        info!("run_all finished (likely due to umount or ENODEV); proceeding to unmount and exit");
                        let _ = shutdown_once.record(ShutdownCause::Completed);
                        Ok(())
                    }
                    Ok(Err(err)) => {
                        error!("fatal error in run_all, cause = {:?}", err);
                        let _ = shutdown_once.record(ShutdownCause::RunAllFailed);
                        // A worker failure is never downgraded to success.
                        Err(err)
                    }
                    Err(e) => {
                        error!("run_all task panicked: {:?}", e);
                        let _ = shutdown_once.record(ShutdownCause::RunAllPanic);
                        Err(e.into())
                    }
                }
            }

            signal_result = quit_signals.wait_quit() => {
                match signal_result {
                    Ok(kind) => {
                        info!("received termination signal {}, initiating graceful shutdown of FUSE session...", kind);
                    }
                    Err(e) => {
                        error!("error waiting for signal: {:?}", e);
                    }
                }

                terminate_session(
                    &mut run_all_handle,
                    &force_tx,
                    &self.shutdown_tx,
                    &shutdown_once,
                    TEARDOWN_GRACE,
                    FORCE_WARN_INTERVAL,
                )
                .await
            }

            signal_result = user1_signal.wait_user1() => {
                match signal_result {
                    Ok(kind) => {
                        info!("received user signal {}, initiating graceful shutdown and persisting FUSE session state...", kind);
                    }
                    Err(e) => {
                        error!("error waiting for signal: {:?}", e);
                    }
                }

                persist_session_with_quit(
                    &mut run_all_handle,
                    &force_tx,
                    &self.shutdown_tx,
                    &shutdown_once,
                    quit_signals.wait_quit(),
                    self.persist(mnts),
                    TEARDOWN_GRACE,
                    FORCE_WARN_INTERVAL,
                )
                .await
            }

            // The watcher fired, so the fd is gone. A normal umount closes the
            // fd too, therefore the event alone is not an error: give the
            // workers a bounded window to wind down and only report a device
            // loss when the session cannot stop on its own.
            lost = device_lost => {
                match lost {
                    Some(event) => {
                        info!(
                            "fd watcher reported a fatal event ({}); waiting up to {:?} for the session to drain",
                            event.describe(),
                            TEARDOWN_GRACE
                        );
                        let outcome = drain_run_all(
                            &mut run_all_handle,
                            &force_tx,
                            &event.describe(),
                            TEARDOWN_GRACE,
                            FORCE_WARN_INTERVAL,
                        )
                        .await;
                        teardown_exit_result(
                            outcome,
                            &format!("fuse device lost ({})", event.describe()),
                        )
                    }
                    // The watcher vanished without a verdict: that is an internal
                    // failure, not "no device problem".
                    None => {
                        error!("fd watcher exited without a verdict; forcing a bounded teardown");
                        let _ = shutdown_once.record(ShutdownCause::WatcherGone);
                        let _ = self.shutdown_tx.send(true);
                        let outcome = drain_run_all(
                            &mut run_all_handle,
                            &force_tx,
                            "fd watcher exited without a verdict",
                            TEARDOWN_GRACE,
                            FORCE_WARN_INTERVAL,
                        )
                        .await;
                        teardown_exit_result(outcome, &DeviceLostEvent::watcher_gone().describe())
                    }
                }
            }
        };

        // Stop the watcher before unmounting: it polls the mount's raw fds.
        cleanup.stop().await;
        info!(
            "fuse session shutting down, cause = {:?}",
            shutdown_once.cause()
        );
        info!("calling fs.unmount() and finishing fuse session");
        self.fs.unmount();
        run_result
    }

    #[cfg(target_os = "linux")]
    fn spawn_fd_watcher(
        &self,
        watch_fds: &[curvine_sys::RawIO],
        shutdown_once: ShutdownOnce,
        enabled: bool,
        lost_tx: oneshot::Sender<DeviceLostEvent>,
    ) -> tokio::task::JoinHandle<()> {
        // Spawn an independent watcher task to detect HUP/ERR on FUSE fd
        let shutdown_tx = self.shutdown_tx.clone();
        let watch_fds_cloned = watch_fds.to_owned();
        self.rt.spawn(watch_fuse_fds(
            watch_fds_cloned,
            shutdown_tx,
            shutdown_once,
            enabled,
            lost_tx,
        ))
    }
}

/// Poll the mounted FUSE fds until one reports a fatal event.
///
/// On such an event the watcher records the shutdown cause, flips the health
/// gauge and hands the verdict to `run()`, which is what turns a dead device
/// into a visible session error instead of a silent stall.
#[cfg(target_os = "linux")]
async fn watch_fuse_fds(
    watch_fds: Vec<RawIO>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_once: ShutdownOnce,
    enabled: bool,
    lost_tx: oneshot::Sender<DeviceLostEvent>,
) {
    use libc::{poll, pollfd, POLLERR, POLLHUP};
    let mut pfds: Vec<pollfd> = watch_fds
        .iter()
        .map(|fd| pollfd {
            fd: *fd,
            events: (POLLERR | POLLHUP) as i16,
            revents: 0,
        })
        .collect();
    loop {
        // Non-blocking poll; do not stall the runtime
        let result = unsafe { poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, 0) };
        let errno = if result < 0 {
            std::io::Error::last_os_error().raw_os_error()
        } else {
            None
        };

        let lost = match classify_fd_watcher_poll(result, &pfds, errno) {
            FdWatcherPollResult::Healthy => None,
            FdWatcherPollResult::Interrupted => continue,
            FdWatcherPollResult::UnhealthyEvent { fd, revents } => {
                info!(
                    "fd_watcher detected fatal event on FUSE fd {}, revents={:#x}; broadcasting shutdown",
                    fd, revents
                );
                Some(DeviceLostEvent {
                    fd,
                    revents,
                    errno: None,
                    gone: false,
                })
            }
            FdWatcherPollResult::PollError { errno } => {
                error!(
                    "fd_watcher poll failed, errno={:?}; broadcasting shutdown",
                    errno
                );
                Some(DeviceLostEvent {
                    fd: -1,
                    revents: 0,
                    errno,
                    gone: false,
                })
            }
        };

        if let Some(event) = lost {
            // Record shutdown and health before broadcasting receiver shutdown.
            let _ = shutdown_once.record(ShutdownCause::FdWatcher);
            if enabled {
                FuseMetrics::with(|m| m.set_kernel_fd_health(false));
            }
            let _ = shutdown_tx.send(true);
            // Hand the verdict to `run()`: without it a dead device can leave
            // the session running, or exiting as if it were clean.
            let _ = lost_tx.send(event);
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

impl<T: FileSystem> FuseSession<T> {
    async fn run_all(
        channels: Vec<FuseChannel<T>>,
        shutdown_rx: watch::Receiver<bool>,
        force_rx: watch::Receiver<bool>,
    ) -> CommonResult<()> {
        let mut workers: JoinSet<FuseResult<()>> = JoinSet::new();

        for channel in channels {
            for receiver in channel.receivers {
                let shutdown_rx = shutdown_rx.clone();
                workers.spawn(async move { receiver.start(shutdown_rx).await });
            }

            for sender in channel.senders {
                let shutdown_rx = shutdown_rx.clone();
                workers.spawn(async move { sender.start(shutdown_rx).await });
            }
        }

        supervise_workers(workers, force_rx).await
    }

    async fn setup_mnts(conf: &FuseConf, fs: &T) -> FuseResult<Vec<FuseMnt>> {
        if let Ok(state_file) = std::env::var(STATE_PATH) {
            Self::restore(&state_file, conf, fs).await
        } else {
            let mut mnts = vec![];
            let all_mnt_paths = conf.get_all_mnt_path()?;
            for path in all_mnt_paths {
                mnts.push(FuseMnt::new(path, conf).map_err(FuseError::from_startup_io_error)?);
            }
            Ok(mnts)
        }
    }

    async fn persist(&self, mnts: Vec<FuseMnt>) -> CommonResult<()> {
        let enabled = self.conf.metrics_enabled;
        let result = self.persist_inner(mnts, enabled).await;
        if enabled {
            let status = if result.is_ok() {
                STATE_STATUS_SUCCESS
            } else {
                STATE_STATUS_ERROR
            };
            FuseMetrics::with(|m| m.record_state_total(true, status));
        }
        result
    }

    async fn persist_inner(&self, mnts: Vec<FuseMnt>, enabled: bool) -> CommonResult<()> {
        let file = self.state_file();
        persist_state_file(&file, |writer| self.persist_to(writer, mnts, enabled)).await
    }

    async fn persist_to(
        &self,
        mut writer: StateWriter,
        mnts: Vec<FuseMnt>,
        enabled: bool,
    ) -> CommonResult<()> {
        let ts = TimeSpent::new();
        info!("persist: task started, path={}", writer.path());

        // Keep the mounts responsible for unmounting until every fallible
        // persist step has completed AND the successor has been spawned (#1080).
        // Disabling auto_unmount before the fd/state/flush/spawn steps turned
        // any failure into a stale mount after the old process exited.
        let mut handoff = MountHandoff::new(mnts);

        {
            let stage = StateStageTimer::start(enabled, true, STATE_STAGE_MOUNT_FDS);
            // Persist mount fds with FD_CLOEXEC cleared; auto_unmount stays on.
            let mut fds = HashMap::new();
            for mnt in handoff.mounts() {
                let flags = sys::fcntl_get(mnt.fd).map_err(|error| {
                    describe_fuse_fd_error(
                        "read FUSE fd flags for reload persistence",
                        mnt.fd,
                        error.into(),
                    )
                })?;
                // Propagate the F_SETFD failure: if clearing FD_CLOEXEC fails the
                // persisted fd cannot be inherited by the child, so the persist must
                // fail rather than silently report success with an unusable state file.
                sys::fcntl_set(mnt.fd, flags & !libc::FD_CLOEXEC).map_err(|error| {
                    describe_fuse_fd_error(
                        "clear FD_CLOEXEC for reload persistence",
                        mnt.fd,
                        error.into(),
                    )
                })?;

                fds.insert(mnt.fd, mnt.path.to_string_lossy().to_string());
            }

            // Save file descriptors and state information to file
            info!("persist: write mount fds {:?}", fds);
            writer.write_struct(&fds)?;
            if let Some(stage) = stage {
                stage.success();
            }
        }

        self.fs.persist(&mut writer).await?;

        // Flush before spawning the restore child, which immediately opens this state file.
        writer.flush()?;

        info!(
            "persist: task completed, path={}, size={}, elapsed={}ms",
            writer.path(),
            ByteUnit::byte_to_string(writer.len()),
            ts.used_ms()
        );

        // Set environment variable to pass state file path and start child process
        let env = reload_env(writer.path().to_owned(), self.fs.client_name());
        if let Some(client_name) = env.get(STATE_CLIENT_NAME) {
            info!(
                "persist: forwarding reload client name {} to the successor",
                client_name
            );
        }

        spawn_with_mount_handoff(&mut handoff, env, CommonUtils::reload_param)?;

        Ok(())
    }

    async fn restore(file: &str, conf: &FuseConf, fs: &T) -> FuseResult<Vec<FuseMnt>> {
        let enabled = conf.metrics_enabled;
        let result = finalize_restore(file, Self::restore_inner(file, conf, fs, enabled).await);
        if enabled {
            let status = if result.is_ok() {
                STATE_STATUS_SUCCESS
            } else {
                STATE_STATUS_ERROR
            };
            FuseMetrics::with(|m| m.record_state_total(false, status));
        }
        result
    }

    async fn restore_inner(
        file: &str,
        conf: &FuseConf,
        fs: &T,
        enabled: bool,
    ) -> FuseResult<Vec<FuseMnt>> {
        // If environment variable exists, restore state information from state file
        let mut mnts = vec![];
        let mut reader =
            StateReader::open_private(file).map_err(FuseError::from_startup_io_error)?;
        let ts = TimeSpent::new();
        info!("restore: task started, path={}", reader.path());

        {
            let stage = StateStageTimer::start(enabled, false, STATE_STAGE_MOUNT_FDS);
            // Read and process mount point file descriptors
            let fds: HashMap<RawIO, String> = reader
                .read_struct()
                .map_err(FuseError::from_startup_io_error)?;
            info!("restore: read mount fds {:?}", fds);
            if fds.is_empty() {
                return Err(FuseError::from(format!(
                    "no fd found in state file {}",
                    reader.path()
                )));
            }
            for (fd, path) in fds {
                let flags = sys::fcntl_get(fd).map_err(|error| {
                    FuseError::from_startup_io_error(describe_fuse_fd_error(
                        "read FUSE fd flags during reload restore",
                        fd,
                        error.into(),
                    ))
                })?;
                sys::fcntl_set(fd, flags | libc::FD_CLOEXEC).map_err(|error| {
                    FuseError::from_startup_io_error(describe_fuse_fd_error(
                        "set FD_CLOEXEC during reload restore",
                        fd,
                        error.into(),
                    ))
                })?;

                let path_buf = PathBuf::from(path);
                mnts.push(
                    FuseMnt::from_fd(path_buf, conf, fd)
                        .map_err(FuseError::from_startup_io_error)?,
                );
            }
            if let Some(stage) = stage {
                stage.success();
            }
        }

        fs.restore(&mut reader).await?;

        info!(
            "restore: task completed, file_path={}, elapsed={}ms",
            reader.path(),
            ts.used_ms()
        );
        Ok(mnts)
    }
}

/// Owns the mounts across the SIGUSR1 handoff and only gives up unmount
/// responsibility once the successor process has been spawned successfully.
///
/// - Before `arm()`: mounts keep `auto_unmount=true`; any persist failure
///   before the spawn point unmounts normally on drop.
/// - After `arm()` and before `commit()` (spawn failed/panicked): rolling back
///   restores `auto_unmount=true`, so dropping the mounts unmounts instead of
///   leaving a stale mount (#1080).
/// - After `commit()` (spawn succeeded): the old process must not unmount the
///   mounts the successor inherited.
struct MountHandoff {
    mnts: Vec<FuseMnt>,
    armed: bool,
}

impl MountHandoff {
    fn new(mnts: Vec<FuseMnt>) -> Self {
        Self { mnts, armed: false }
    }

    fn mounts(&self) -> &[FuseMnt] {
        &self.mnts
    }

    fn arm(&mut self) {
        for mnt in &mut self.mnts {
            mnt.auto_unmount(false);
        }
        self.armed = true;
    }

    fn commit(&mut self) {
        self.armed = false;
    }

    fn rollback_if_armed(&mut self) {
        if self.armed {
            for mnt in &mut self.mnts {
                mnt.auto_unmount(true);
            }
            self.armed = false;
        }
    }
}

impl Drop for MountHandoff {
    fn drop(&mut self) {
        self.rollback_if_armed();
    }
}

fn spawn_with_mount_handoff<F>(
    handoff: &mut MountHandoff,
    env: HashMap<String, String>,
    spawn: F,
) -> CommonResult<()>
where
    F: FnOnce(HashMap<String, String>) -> CommonResult<()>,
{
    handoff.arm();
    if let Err(e) = spawn(env) {
        handoff.rollback_if_armed();
        return Err(e);
    }
    handoff.commit();
    Ok(())
}

/// A successful restore consumes the state file and makes it disposable
/// (#2716). A failed restore keeps it: it is the only record of what the old
/// process persisted and must remain for fail-closed diagnosis (T-HR-08).
fn finalize_restore(file: &str, result: FuseResult<Vec<FuseMnt>>) -> FuseResult<Vec<FuseMnt>> {
    if result.is_ok() {
        discard_state_file(file, "restored");
    }
    result
}

/// Writes a reload state file and removes it if the write fails or the future
/// is cancelled before the successor owns it.
///
/// Only a file created here may be removed here: a creation error (including
/// the exclusive create refusing a name that already exists) propagates as-is
/// and the cleanup never runs, so a preexisting file that this persist does not
/// own survives.
async fn persist_state_file<F, Fut>(file: &str, write: F) -> CommonResult<()>
where
    F: FnOnce(StateWriter) -> Fut,
    Fut: std::future::Future<Output = CommonResult<()>>,
{
    struct StateFileCleanup<'a> {
        file: &'a str,
        keep: bool,
    }

    impl Drop for StateFileCleanup<'_> {
        fn drop(&mut self) {
            if !self.keep {
                discard_state_file(self.file, "failed or aborted persist");
            }
        }
    }

    let writer = StateWriter::create_private(file)?;
    let mut cleanup = StateFileCleanup { file, keep: false };
    let result = write(writer).await;
    cleanup.keep = result.is_ok();
    result
}

/// Removes a leftover state file, tolerating an absent one.
fn discard_state_file(file: &str, context: &str) {
    match std::fs::remove_file(file) {
        Ok(()) => info!("discarded state file ({}) {}", context, file),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => warn!("could not discard state file ({}) {}: {}", context, file, e),
    }
}

#[cfg(test)]
mod discard_state_file_tests {
    use super::{discard_state_file, finalize_restore, persist_state_file};
    use crate::FuseError;
    use std::cell::Cell;
    use std::path::Path;
    use std::time::Duration;

    fn unique_temp_path() -> String {
        let dir = std::env::temp_dir();
        let name = format!(
            "curvine_fuse_discard_test_{}_{:016x}",
            std::process::id(),
            curvine_runtime::common::Utils::rand_id()
        );
        dir.join(name).to_string_lossy().to_string()
    }

    #[test]
    fn removes_an_existing_state_file() {
        let path = unique_temp_path();
        std::fs::write(&path, b"state").unwrap();

        discard_state_file(&path, "test");

        assert!(!Path::new(&path).exists());
    }

    #[test]
    fn a_missing_file_is_not_an_error() {
        let path = unique_temp_path();
        discard_state_file(&path, "test"); // must not panic
        assert!(!Path::new(&path).exists());
    }

    // A persist that fails after creating the file owns that file: remove it.
    #[tokio::test]
    async fn a_post_creation_persist_failure_removes_the_new_file() {
        let path = unique_temp_path();

        let result = persist_state_file(&path, |mut writer| async move {
            writer.write_all(b"partial")?;
            Err(std::io::Error::other("persist body failed").into())
        })
        .await;

        assert!(result.is_err());
        assert!(
            !Path::new(&path).exists(),
            "a failed persist must remove the file it created"
        );
    }

    // The successor consumes the file, so a successful persist keeps it until
    // the successor's restore finishes with it.
    #[tokio::test]
    async fn a_successful_persist_keeps_the_state_file() {
        let path = unique_temp_path();

        persist_state_file(&path, |mut writer| async move {
            writer.write_all(b"state")?;
            Ok(())
        })
        .await
        .expect("persist must succeed");

        assert!(Path::new(&path).exists());
        discard_state_file(&path, "test cleanup");
    }

    #[tokio::test]
    async fn a_cancelled_persist_removes_the_new_file() {
        let path = unique_temp_path();

        let result = tokio::time::timeout(
            Duration::from_millis(20),
            persist_state_file(&path, |mut writer| async move {
                writer.write_all(b"partial")?;
                std::future::pending::<()>().await;
                Ok(())
            }),
        )
        .await;

        assert!(result.is_err(), "the persist future must be cancelled");
        assert!(
            !Path::new(&path).exists(),
            "dropping a cancelled persist must remove the file it created"
        );
    }

    #[test]
    fn failed_restore_keeps_the_state_file() {
        let path = unique_temp_path();
        std::fs::write(&path, b"state").unwrap();

        let result: crate::FuseResult<Vec<super::FuseMnt>> = finalize_restore(
            &path,
            Err(FuseError::from_errno_msg(
                libc::EIO,
                std::io::Error::other("restore failed").into(),
            )),
        );

        assert!(result.is_err());
        assert!(
            Path::new(&path).exists(),
            "a failed restore must keep the state file for diagnosis"
        );
        discard_state_file(&path, "test cleanup");
    }

    #[test]
    fn successful_restore_removes_the_state_file() {
        let path = unique_temp_path();
        std::fs::write(&path, b"state").unwrap();

        let result = finalize_restore(&path, Ok(Vec::new()));

        assert!(result.is_ok());
        assert!(
            !Path::new(&path).exists(),
            "a successful restore must consume the state file"
        );
    }

    // Creation failed, so this persist created nothing: an existing file with
    // that name belongs to someone else and must survive.
    #[tokio::test]
    async fn a_creation_failure_preserves_a_preexisting_file() {
        let path = unique_temp_path();
        std::fs::write(&path, b"preexisting").unwrap();
        let body_ran = Cell::new(false);

        let result = persist_state_file(&path, |_writer| {
            body_ran.set(true);
            async move { Ok(()) }
        })
        .await;

        assert!(result.is_err(), "exclusive creation must refuse the name");
        assert!(!body_ran.get(), "the write body must not run");
        assert_eq!(
            std::fs::read(&path).unwrap(),
            b"preexisting",
            "a file this persist did not create must not be removed"
        );
        std::fs::remove_file(&path).unwrap();
    }
}

#[cfg(all(test, target_os = "linux"))]
mod mount_handoff_tests {
    use super::{spawn_with_mount_handoff, MountHandoff};
    use crate::session::FuseMnt;
    use std::cell::Cell;
    use std::collections::HashMap;
    use std::path::PathBuf;

    fn temp_mnt(label: &str) -> FuseMnt {
        FuseMnt::test_mnt(
            PathBuf::from(format!(
                "/nonexistent/curvine-handoff-{label}-{}",
                std::process::id()
            )),
            true,
        )
    }

    #[test]
    fn persist_failure_before_spawn_keeps_auto_unmount_enabled() {
        let handoff = MountHandoff::new(vec![temp_mnt("early-a"), temp_mnt("early-b")]);

        assert!(
            handoff.mounts().iter().all(FuseMnt::auto_unmount_enabled),
            "mounts must keep unmount responsibility until arming for spawn"
        );
    }

    #[test]
    fn spawn_failure_restores_auto_unmount_for_every_mount() {
        let mut handoff = MountHandoff::new(vec![temp_mnt("spawn-a"), temp_mnt("spawn-b")]);
        let calls = Cell::new(0);

        let err = spawn_with_mount_handoff(&mut handoff, HashMap::new(), |_env| {
            calls.set(calls.get() + 1);
            Err(std::io::Error::other("spawn failed").into())
        })
        .expect_err("spawn failure must propagate");

        assert_eq!(calls.get(), 1);
        assert!(err.to_string().contains("spawn failed"));
        assert!(
            handoff.mounts().iter().all(FuseMnt::auto_unmount_enabled),
            "a failed spawn must unmount all mounts instead of leaving stale ones (#1080)"
        );
    }

    #[test]
    fn successful_spawn_commits_handoff_without_unmount() {
        let mut handoff = MountHandoff::new(vec![temp_mnt("success")]);
        let env = HashMap::from([("CURVINE_FUSE_STATE_PATH".to_string(), "state".to_string())]);
        let observed = std::cell::RefCell::new(None);

        spawn_with_mount_handoff(&mut handoff, env, |env| {
            *observed.borrow_mut() = Some(env);
            Ok(())
        })
        .expect("successful spawn must succeed");

        assert_eq!(
            observed
                .borrow()
                .as_ref()
                .and_then(|env| env.get("CURVINE_FUSE_STATE_PATH"))
                .map(String::as_str),
            Some("state")
        );
        assert!(
            !handoff.mounts()[0].auto_unmount_enabled(),
            "a spawned successor owns the mounts; the old process must not unmount them"
        );
    }

    #[test]
    fn rollback_after_spawn_failure_is_idempotent() {
        let mut handoff = MountHandoff::new(vec![temp_mnt("rollback")]);

        handoff.arm();
        assert!(!handoff.mounts()[0].auto_unmount_enabled());
        handoff.rollback_if_armed();
        handoff.rollback_if_armed();

        assert!(handoff.mounts()[0].auto_unmount_enabled());
    }
}

#[cfg(all(test, target_os = "linux"))]
mod fd_watcher_tests {
    use super::{classify_fd_watcher_poll, FdWatcherPollResult};
    use libc::{pollfd, EINTR, EIO, POLLERR, POLLHUP, POLLIN, POLLNVAL};

    #[test]
    fn pollnval_is_unhealthy() {
        let pfds = [pollfd {
            fd: 42,
            events: (POLLERR | POLLHUP) as i16,
            revents: POLLNVAL as i16,
        }];

        assert_eq!(
            classify_fd_watcher_poll(1, &pfds, None),
            FdWatcherPollResult::UnhealthyEvent {
                fd: 42,
                revents: POLLNVAL as i16,
            }
        );
    }

    #[test]
    fn interrupted_poll_is_retried() {
        assert_eq!(
            classify_fd_watcher_poll(-1, &[], Some(EINTR)),
            FdWatcherPollResult::Interrupted
        );
    }

    #[test]
    fn non_eintr_poll_error_is_unhealthy() {
        assert_eq!(
            classify_fd_watcher_poll(-1, &[], Some(EIO)),
            FdWatcherPollResult::PollError { errno: Some(EIO) }
        );
    }

    #[test]
    fn non_fatal_revents_remain_healthy() {
        let pfds = [pollfd {
            fd: 42,
            events: POLLIN as i16,
            revents: POLLIN as i16,
        }];

        assert_eq!(
            classify_fd_watcher_poll(1, &pfds, None),
            FdWatcherPollResult::Healthy
        );
    }
}

#[cfg(test)]
mod cleanup_guard_tests {
    use super::RunCleanupGuard;

    #[tokio::test]
    async fn drop_aborts_the_watcher_handle() {
        // A long-lived task that would never finish on its own.
        let handle = tokio::spawn(async {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
            }
        });
        let abort_handle = handle.abort_handle();
        assert!(!abort_handle.is_finished(), "task runs before guard drop");

        {
            let _guard = RunCleanupGuard {
                watcher: Some(handle),
                enabled: false, // avoid touching the process-global health gauge
            };
        } // guard drops here -> aborts the task

        // Give the runtime a tick to process the abort.
        tokio::task::yield_now().await;
        assert!(
            abort_handle.is_finished(),
            "guard Drop must abort the watcher task"
        );
    }

    #[test]
    fn drop_without_watcher_is_a_noop() {
        let _guard = RunCleanupGuard {
            watcher: None,
            enabled: false,
        };
        // dropping here must not panic
    }

    #[test]
    fn close_out_health_sets_zero_only_when_enabled() {
        use std::cell::Cell;
        let set: Cell<Option<bool>> = Cell::new(None);

        super::close_out_health(true, |h| set.set(Some(h)));
        assert_eq!(set.get(), Some(false), "enabled => sets health to 0");

        set.set(None);
        super::close_out_health(false, |h| set.set(Some(h)));
        assert_eq!(set.get(), None, "disabled => does not touch health");
    }
}

#[cfg(test)]
mod run_all_shutdown_result_tests {
    use super::flatten_run_all_result;

    #[test]
    fn clean_inner_result_succeeds() {
        assert!(flatten_run_all_result(Ok(Ok(()))).is_ok());
    }

    #[test]
    fn inner_run_all_error_is_preserved() {
        let inner: curvine_core_error::CommonResult<()> =
            Err(std::io::Error::other("receiver failed").into());

        let err = flatten_run_all_result(Ok(inner)).expect_err("inner error must be returned");

        assert_eq!(err.to_string(), "receiver failed");
    }

    #[tokio::test]
    async fn join_error_is_preserved() {
        let handle = tokio::spawn(async {
            std::future::pending::<()>().await;
            Ok::<(), curvine_core_error::CommonError>(())
        });
        handle.abort();

        let err = flatten_run_all_result(handle.await).expect_err("join error must be returned");

        assert!(err.to_string().contains("cancelled"));
    }
}

#[cfg(all(test, target_os = "linux"))]
mod device_lost_tests {
    use super::{teardown_exit_result, DeviceLostEvent, DrainOutcome};

    fn stalled_event() -> DeviceLostEvent {
        DeviceLostEvent {
            fd: 42,
            revents: 0x10,
            errno: None,
            gone: false,
        }
    }

    #[test]
    fn a_clean_teardown_stays_successful() {
        // A normal umount closes /dev/fuse as well, so the watcher fires on
        // every unmount: as long as the workers wind down, the session is fine.
        assert!(teardown_exit_result(DrainOutcome::Completed(Ok(())), "fuse device lost").is_ok());
    }

    #[test]
    fn an_existing_run_all_error_is_preserved() {
        let err = teardown_exit_result(
            DrainOutcome::Completed(Err(std::io::Error::other("receiver failed").into())),
            "fuse device lost",
        )
        .expect_err("run_all error must survive");

        assert_eq!(err.to_string(), "receiver failed");
    }

    #[test]
    fn a_forced_teardown_is_a_device_lost_error() {
        let err = teardown_exit_result(
            DrainOutcome::Forced(Ok(())),
            &format!("fuse device lost ({})", stalled_event().describe()),
        )
        .expect_err("a session that cannot stop on a dead device must fail");

        assert!(err.to_string().contains("device lost"), "got: {err}");
        assert!(err.to_string().contains("fd 42"), "got: {err}");
        assert!(err.to_string().contains("0x10"), "got: {err}");
    }

    #[test]
    fn a_forced_teardown_keeps_the_worker_error() {
        let err = teardown_exit_result(
            DrainOutcome::Forced(Err(std::io::Error::other("receiver failed").into())),
            &format!("fuse device lost ({})", stalled_event().describe()),
        )
        .expect_err("a forced teardown with a worker error must fail");

        // The worker root cause outranks the bare device event.
        assert!(err.to_string().contains("receiver failed"), "got: {err}");
        assert!(err.to_string().contains("fd 42"), "got: {err}");
    }

    #[test]
    fn a_watcher_gone_teardown_names_the_event() {
        let err = teardown_exit_result(
            DrainOutcome::Forced(Ok(())),
            &DeviceLostEvent::watcher_gone().describe(),
        )
        .expect_err("a watcher without a verdict must fail");

        assert!(err.to_string().contains("without a verdict"), "got: {err}");
    }

    #[tokio::test]
    async fn the_watcher_hands_the_verdict_of_a_dead_fd_to_the_session() {
        use super::{watch_fuse_fds, ShutdownOnce};
        use std::time::Duration;

        let mut fds = [0i32; 2];
        assert_eq!(
            unsafe { libc::pipe(fds.as_mut_ptr()) },
            0,
            "pipe() must succeed"
        );
        let (read_fd, write_fd) = (fds[0], fds[1]);

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let (lost_tx, lost_rx) = tokio::sync::oneshot::channel();
        let watcher = tokio::spawn(watch_fuse_fds(
            vec![read_fd],
            shutdown_tx,
            ShutdownOnce::new(false),
            false,
            lost_tx,
        ));

        // Closing the write end is what a disappearing device looks like to
        // poll(2): the read end reports POLLHUP.
        unsafe { libc::close(write_fd) };

        let event = tokio::time::timeout(Duration::from_secs(2), lost_rx)
            .await
            .expect("the watcher must report a dead fd")
            .expect("the verdict channel must be fed");

        assert_eq!(event.fd, read_fd, "the event must name the watched fd");
        assert!(
            event.revents & (libc::POLLHUP as i16) != 0
                || event.revents & (libc::POLLERR as i16) != 0,
            "expected POLLHUP/POLLERR, got revents={:#x}",
            event.revents
        );

        unsafe { libc::close(read_fd) };
        watcher.await.expect("watcher task must finish");
    }
}

#[cfg(all(test, target_os = "linux"))]
mod teardown_orchestration_tests {
    use super::{
        drain_run_all, persist_session, persist_session_with_quit, supervise_workers,
        terminate_session, DrainOutcome, RunCleanupGuard,
    };
    use crate::fuse_metrics::{ShutdownCause, ShutdownOnce};
    use crate::FuseError;
    use curvine_core_error::CommonError;
    use curvine_sys::SignalKind;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::watch;
    use tokio::task::{JoinHandle, JoinSet};

    fn worker_error(message: &'static str) -> FuseError {
        FuseError::from_errno_msg(libc::EIO, std::io::Error::other(message).into())
    }

    /// Stand-in for `run_all` whose workers ignore the graceful shutdown
    /// request: it only finishes once the persistent force state is set.
    fn stalled_session() -> (
        watch::Sender<bool>,
        JoinHandle<curvine_core_error::CommonResult<()>>,
    ) {
        let (force_tx, mut force_rx) = watch::channel(false);
        let run_all = tokio::spawn(async move {
            while !*force_rx.borrow() {
                if force_rx.changed().await.is_err() {
                    break;
                }
            }
            Err::<(), CommonError>(std::io::Error::other("force-cancelled").into())
        });
        (force_tx, run_all)
    }

    fn cancellation_flag() -> (Arc<AtomicBool>, impl Fn() -> bool) {
        let flag = Arc::new(AtomicBool::new(false));
        let reader = flag.clone();
        (flag, move || reader.load(Ordering::SeqCst))
    }

    /// A worker that never finishes on its own; `Drop` records that it was
    /// actually cancelled and joined (not merely dropped by the runtime).
    fn pending_worker(
        flag: Arc<AtomicBool>,
    ) -> impl std::future::Future<Output = crate::FuseResult<()>> {
        struct MarkOnDrop(Arc<AtomicBool>);
        impl Drop for MarkOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        async move {
            let _guard = MarkOnDrop(flag);
            std::future::pending::<()>().await;
            Ok(())
        }
    }

    fn drop_marker(flag: Arc<AtomicBool>) -> impl Send + 'static {
        struct MarkOnDrop(Arc<AtomicBool>);
        impl Drop for MarkOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        MarkOnDrop(flag)
    }

    #[tokio::test]
    async fn a_worker_error_cancels_and_joins_the_rest() {
        let mut workers: JoinSet<crate::FuseResult<()>> = JoinSet::new();
        workers.spawn(async { Err(worker_error("receiver failed")) });
        let (cancelled, was_cancelled) = cancellation_flag();
        workers.spawn(pending_worker(cancelled));

        // Keep the sender alive so the force branch never fires: the first
        // worker error alone must stop the rest.
        let (_force_tx, force_rx) = watch::channel(false);
        let err = supervise_workers(workers, force_rx)
            .await
            .expect_err("the first worker error must surface");

        assert!(err.to_string().contains("receiver failed"), "got: {err}");
        assert!(
            was_cancelled(),
            "the remaining worker must be aborted and joined before returning"
        );
    }

    #[tokio::test]
    async fn force_cancels_and_joins_every_worker() {
        let mut workers: JoinSet<crate::FuseResult<()>> = JoinSet::new();
        let (cancelled_a, was_a) = cancellation_flag();
        let (cancelled_b, was_b) = cancellation_flag();
        workers.spawn(pending_worker(cancelled_a));
        workers.spawn(pending_worker(cancelled_b));

        let (force_tx, force_rx) = watch::channel(false);
        let supervisor = tokio::spawn(supervise_workers(workers, force_rx));
        force_tx.send(true).expect("force receiver is alive");

        let err = tokio::time::timeout(Duration::from_secs(2), supervisor)
            .await
            .expect("force must not hang")
            .expect("supervisor must not panic")
            .expect_err("a forced teardown must fail the session");

        assert!(err.to_string().contains("force-cancelled"), "got: {err}");
        assert!(
            was_a() && was_b(),
            "every worker must be cancelled and joined"
        );
    }

    #[tokio::test]
    async fn a_dropped_force_sender_does_not_spin() {
        let mut workers: JoinSet<crate::FuseResult<()>> = JoinSet::new();
        workers.spawn(async { Ok(()) });

        let (force_tx, force_rx) = watch::channel(false);
        drop(force_tx);

        let out =
            tokio::time::timeout(Duration::from_secs(2), supervise_workers(workers, force_rx))
                .await
                .expect("a closed force channel must not busy-loop");

        assert!(out.is_ok(), "workers finished cleanly");
    }

    #[tokio::test]
    async fn drain_preserves_a_fast_worker_error() {
        let mut run_all: JoinHandle<curvine_core_error::CommonResult<()>> = tokio::spawn(async {
            Err::<(), CommonError>(std::io::Error::other("receiver failed").into())
        });
        let (force_tx, _force_rx) = watch::channel(false);

        let outcome = drain_run_all(
            &mut run_all,
            &force_tx,
            "fd watcher verdict",
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await;

        match outcome {
            DrainOutcome::Completed(Err(err)) => {
                assert!(err.to_string().contains("receiver failed"), "got: {err}");
            }
            other => panic!("a fast worker error must stay Completed, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn drain_forces_a_stalled_session() {
        let (force_tx, mut run_all) = stalled_session();

        let started = std::time::Instant::now();
        let outcome = drain_run_all(
            &mut run_all,
            &force_tx,
            "fd watcher verdict",
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await;

        match outcome {
            DrainOutcome::Forced(Err(err)) => {
                assert!(err.to_string().contains("force-cancelled"), "got: {err}");
            }
            other => panic!("a stalled session must be forced, got {:?}", other),
        }
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the forced path must be bounded"
        );
    }

    /// The SIGTERM arm itself must stay bounded: reverting it to
    /// `flatten_run_all_result(run_all_handle.await)` has to fail this test.
    #[tokio::test]
    async fn sigterm_arm_fails_bounded_when_a_worker_ignores_shutdown() {
        let (force_tx, mut run_all) = stalled_session();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let started = std::time::Instant::now();

        let err = terminate_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await
        .expect_err("a worker that ignores shutdown must fail the SIGTERM arm");

        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the SIGTERM arm must be bounded"
        );
        let message = err.to_string();
        assert!(message.contains("termination signal"), "got: {message}");
        assert!(message.contains("force-cancelled"), "got: {message}");
        assert!(
            *shutdown_rx.borrow_and_update(),
            "the arm must broadcast the shutdown request"
        );
        assert_eq!(shutdown_once.cause(), ShutdownCause::TermSignal);
    }

    #[tokio::test]
    async fn sigterm_arm_keeps_a_clean_shutdown_successful() {
        let (force_tx, _force_rx) = watch::channel(false);
        let mut run_all: JoinHandle<curvine_core_error::CommonResult<()>> =
            tokio::spawn(async { Ok(()) });
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);

        let result = terminate_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await;

        assert!(
            result.is_ok(),
            "a clean SIGTERM shutdown must keep exit code 0: {:?}",
            result.err()
        );
        assert_eq!(shutdown_once.cause(), ShutdownCause::TermSignal);
    }

    #[tokio::test]
    async fn sigterm_arm_keeps_a_worker_error() {
        let (force_tx, _force_rx) = watch::channel(false);
        let mut run_all: JoinHandle<curvine_core_error::CommonResult<()>> = tokio::spawn(async {
            Err::<(), CommonError>(std::io::Error::other("receiver failed").into())
        });
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);

        let err = terminate_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await
        .expect_err("a worker failure during SIGTERM shutdown must fail the session");

        assert!(err.to_string().contains("receiver failed"), "got: {err}");
    }

    /// The SIGUSR1 arm must not persist after a forced teardown: the aborted
    /// requests may have left handles behind, so the map would be an
    /// interrupted-request view.
    #[tokio::test]
    async fn sigusr1_arm_skips_persist_when_the_teardown_is_forced() {
        let (force_tx, mut run_all) = stalled_session();
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let persist_calls = Arc::new(AtomicUsize::new(0));
        let calls = persist_calls.clone();

        let err = persist_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await
        .expect_err("a forced SIGUSR1 teardown must fail the session");

        assert_eq!(
            persist_calls.load(Ordering::SeqCst),
            0,
            "a forced teardown must not persist state"
        );
        let message = err.to_string();
        assert!(message.contains("user signal"), "got: {message}");
        assert!(message.contains("force-cancelled"), "got: {message}");
        assert_eq!(shutdown_once.cause(), ShutdownCause::User1Persist);
    }

    #[tokio::test]
    async fn sigusr1_arm_persists_after_a_clean_drain() {
        let (force_tx, _force_rx) = watch::channel(false);
        let mut run_all: JoinHandle<curvine_core_error::CommonResult<()>> =
            tokio::spawn(async { Ok(()) });
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let persist_calls = Arc::new(AtomicUsize::new(0));
        let calls = persist_calls.clone();

        let result = persist_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await;

        assert!(
            result.is_ok(),
            "a clean SIGUSR1 shutdown must succeed: {:?}",
            result.err()
        );
        assert_eq!(
            persist_calls.load(Ordering::SeqCst),
            1,
            "a clean drain must persist the state exactly once"
        );
        assert_eq!(shutdown_once.cause(), ShutdownCause::User1Persist);
    }

    #[tokio::test]
    async fn sigusr1_arm_refuses_persist_after_a_worker_error() {
        let (force_tx, _force_rx) = watch::channel(false);
        let mut run_all: JoinHandle<curvine_core_error::CommonResult<()>> = tokio::spawn(async {
            Err::<(), CommonError>(std::io::Error::other("receiver failed").into())
        });
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let persist_calls = Arc::new(AtomicUsize::new(0));
        let calls = persist_calls.clone();

        let err = persist_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await
        .expect_err("a worker failure during SIGUSR1 shutdown must fail the session");

        assert!(err.to_string().contains("receiver failed"), "got: {err}");
        assert_eq!(
            persist_calls.load(Ordering::SeqCst),
            0,
            "a failed drain must not persist state"
        );
    }

    /// T-HR-05: forced worker draining drops the persist future (and with it
    /// MountHandoff) without ever entering its body, so no successor is spawned
    /// and every mount is released by Drop.
    #[tokio::test]
    async fn sigusr1_forced_teardown_drops_persist_future_without_spawn() {
        let (force_tx, mut run_all) = stalled_session();
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let started = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let started_flag = started.clone();
        let marker = drop_marker(dropped.clone());

        let err = persist_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            async move {
                started_flag.store(true, Ordering::SeqCst);
                let _marker = marker;
                std::future::pending::<()>().await;
                Ok(())
            },
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await
        .expect_err("a forced SIGUSR1 teardown must fail the session");

        assert!(err.to_string().contains("force-cancelled"), "got: {err}");
        assert!(
            !started.load(Ordering::SeqCst),
            "the persist body must never start after a forced drain"
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "the persist future and its MountHandoff must be dropped"
        );
    }

    #[tokio::test]
    async fn sigusr1_worker_error_drops_persist_future_without_spawn() {
        let (force_tx, _force_rx) = watch::channel(false);
        let mut run_all: JoinHandle<curvine_core_error::CommonResult<()>> = tokio::spawn(async {
            Err::<(), CommonError>(std::io::Error::other("receiver failed").into())
        });
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let started = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let started_flag = started.clone();
        let marker = drop_marker(dropped.clone());

        let err = persist_session(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            async move {
                started_flag.store(true, Ordering::SeqCst);
                let _marker = marker;
                std::future::pending::<()>().await;
                Ok(())
            },
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await
        .expect_err("a worker failure must fail the session");

        assert!(err.to_string().contains("receiver failed"), "got: {err}");
        assert!(!started.load(Ordering::SeqCst));
        assert!(dropped.load(Ordering::SeqCst));
    }

    /// T-HR-06: SIGTERM during the persist phase cancels the handoff future
    /// instead of waiting for the successor spawn.
    #[tokio::test]
    async fn sigterm_during_persist_aborts_handoff() {
        let (force_tx, _force_rx) = watch::channel(false);
        let mut run_all: JoinHandle<curvine_core_error::CommonResult<()>> =
            tokio::spawn(async { Ok(()) });
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let started = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let started_flag = started.clone();
        let marker = drop_marker(dropped.clone());
        let quit_started = started.clone();

        let quit = async move {
            while !quit_started.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
            Ok::<_, std::io::Error>(SignalKind::Terminate)
        };

        let result = tokio::time::timeout(
            Duration::from_secs(2),
            persist_session_with_quit(
                &mut run_all,
                &force_tx,
                &shutdown_tx,
                &shutdown_once,
                quit,
                async move {
                    started_flag.store(true, Ordering::SeqCst);
                    let _marker = marker;
                    std::future::pending::<()>().await;
                    Ok(())
                },
                Duration::from_millis(50),
                Duration::from_millis(20),
            ),
        )
        .await
        .expect("quit during persist must not hang");

        assert!(
            result.is_ok(),
            "terminating a drained session during persist must be decisive: {:?}",
            result.err()
        );
        assert!(started.load(Ordering::SeqCst));
        assert!(
            dropped.load(Ordering::SeqCst),
            "the cancelled persist future must run its cleanup guards"
        );
    }

    /// T-HR-06: SIGTERM already queued while workers drain wins over starting a
    /// persist and still goes through the bounded termination teardown.
    #[tokio::test]
    async fn sigterm_during_drain_skips_persist_and_terminates() {
        let (force_tx, mut run_all) = stalled_session();
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown_once = ShutdownOnce::new(false);
        let started = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let started_flag = started.clone();
        let marker = drop_marker(dropped.clone());

        let err = persist_session_with_quit(
            &mut run_all,
            &force_tx,
            &shutdown_tx,
            &shutdown_once,
            async { Ok::<_, std::io::Error>(SignalKind::Terminate) },
            async move {
                started_flag.store(true, Ordering::SeqCst);
                let _marker = marker;
                std::future::pending::<()>().await;
                Ok(())
            },
            Duration::from_millis(50),
            Duration::from_millis(20),
        )
        .await
        .expect_err("a stalled session terminated during drain must fail");

        assert!(err.to_string().contains("termination signal"), "got: {err}");
        assert!(!started.load(Ordering::SeqCst), "persist must be skipped");
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn the_cleanup_guard_stops_the_watcher_before_unmount() {
        let mut guard = RunCleanupGuard {
            watcher: Some(tokio::spawn(async {
                std::future::pending::<()>().await;
            })),
            enabled: false,
        };

        guard.stop().await;

        assert!(guard.watcher.is_none(), "stop() must take the handle");
    }
}

#[cfg(test)]
mod reload_env_tests {
    use super::{reload_env, STATE_CLIENT_NAME, STATE_PATH};

    const STATE_FILE: &str = "/tmp/curvine_fuse_state_42.data";

    /// Pin the wire names: the successor reads them literally, and a silent
    /// rename here would cut the handoff with every other test green (#2693).
    #[test]
    fn reload_env_keys_match_the_handoff_contract() {
        assert_eq!(STATE_PATH, "CURVINE_FUSE_STATE_PATH");
        assert_eq!(STATE_CLIENT_NAME, "CURVINE_FUSE_STATE_CLIENT_NAME");
    }

    #[test]
    fn reload_env_publishes_the_mounts_own_client_name() {
        // persist passes FileSystem::client_name(): the mount's current name,
        // which is the one a previous reload adopted, not the inherited env
        // value read at startup.
        let env = reload_env(STATE_FILE.to_owned(), Some("client-1".to_string()));
        assert_eq!(env.get(STATE_PATH).map(String::as_str), Some(STATE_FILE));
        assert_eq!(
            env.get(STATE_CLIENT_NAME).map(String::as_str),
            Some("client-1")
        );
    }

    #[test]
    fn reload_env_omits_the_client_name_when_the_file_system_has_none() {
        // A test/local file system reports no client name: the successor must
        // generate a fresh UUID instead of adopting a blank one.
        let env = reload_env(STATE_FILE.to_owned(), None);
        assert_eq!(env.get(STATE_PATH).map(String::as_str), Some(STATE_FILE));
        assert!(!env.contains_key(STATE_CLIENT_NAME));
    }
}

#[cfg(test)]
mod reload_client_name_tests {
    use super::reload_client_name_from;

    fn state_path() -> Option<String> {
        Some("/tmp/curvine_fuse_state_42.data".to_string())
    }

    #[test]
    fn a_reload_child_adopts_the_forwarded_client_name() {
        let name = reload_client_name_from(state_path(), Some("  client-1  ".to_string()));
        assert_eq!(name.as_deref(), Some("client-1"));
    }

    #[test]
    fn a_fresh_mount_ignores_a_client_name_var_without_state_path() {
        // STATE_CLIENT_NAME alone must not leak a stale identity into a fresh
        // mount: only a genuine reload child (STATE_PATH set) adopts it.
        assert_eq!(
            reload_client_name_from(None, Some("client-1".to_string())),
            None
        );
    }

    #[test]
    fn a_reload_child_without_a_usable_name_gets_none() {
        // A pre-#2693 predecessor publishes no name: the successor falls back to
        // a generated UUID instead of adopting a blank one.
        assert_eq!(reload_client_name_from(state_path(), None), None);
        assert_eq!(
            reload_client_name_from(state_path(), Some("   ".to_string())),
            None
        );
    }
}
