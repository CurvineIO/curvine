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

#![allow(unused)]

use crate::SysResult;
use log::info;

/// Signal kinds that can be received by the process
/// Values match the standard Linux signal numbers
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum SignalKind {
    /// SIGHUP (1) - Hangup detected on controlling terminal or death of controlling process
    Hangup = 1,

    /// SIGINT (2) - Interrupt from keyboard (Ctrl+C)
    Interrupt = 2,

    /// SIGQUIT (3) - Quit from keyboard (Ctrl+\)
    Quit = 3,

    /// SIGUSR1 (10) - User-defined signal 1
    User1 = 10,

    /// SIGUSR2 (12) - User-defined signal 2
    User2 = 12,

    /// SIGTERM (15) - Termination signal
    Terminate = 15,
}

impl SignalKind {
    pub fn as_raw_value(self) -> i32 {
        self as i32
    }

    pub fn from_raw(signum: i32) -> Option<Self> {
        match signum {
            1 => Some(Self::Hangup),
            2 => Some(Self::Interrupt),
            3 => Some(Self::Quit),
            10 => Some(Self::User1),
            12 => Some(Self::User2),
            15 => Some(Self::Terminate),
            _ => None,
        }
    }
}

impl std::fmt::Display for SignalKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Hangup => write!(f, "SIGHUP"),
            Self::Interrupt => write!(f, "SIGINT"),
            Self::Quit => write!(f, "SIGQUIT"),
            Self::Terminate => write!(f, "SIGTERM"),
            Self::User1 => write!(f, "SIGUSR1"),
            Self::User2 => write!(f, "SIGUSR2"),
        }
    }
}

/// What a signal asks the process to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalEvent {
    /// A termination signal: shut the session down and unmount.
    Quit(SignalKind),

    /// SIGUSR1: persist the session state and hand over to a successor.
    User1,
}

/// Owns the process signal streams.
///
/// Constructing the watch is what asks the kernel to deliver these signals to us
/// instead of applying their default action, so a `SignalWatch` must be installed
/// before any work that a signal may interrupt. Signals that arrive while nobody
/// is waiting on the watch are buffered by the streams and returned by the next
/// [`SignalWatch::next`] call, which is what makes a signal that reaches a
/// hot-restart successor during its restore safe.
#[cfg(target_os = "linux")]
pub struct SignalWatch {
    terminate: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
    quit: tokio::signal::unix::Signal,
    hangup: tokio::signal::unix::Signal,
    user1: tokio::signal::unix::Signal,
}

#[cfg(target_os = "linux")]
impl SignalWatch {
    /// Installs the handlers for SIGTERM, SIGINT, SIGQUIT, SIGHUP and SIGUSR1.
    ///
    /// Must be called from within a Tokio runtime that has the signal driver
    /// enabled; `tokio::signal::unix::signal` panics otherwise.
    pub fn install() -> SysResult<Self> {
        use tokio::signal::unix::{signal, SignalKind as TokioSignalKind};

        let watch = Self {
            terminate: signal(TokioSignalKind::terminate())?,
            interrupt: signal(TokioSignalKind::interrupt())?,
            quit: signal(TokioSignalKind::quit())?,
            hangup: signal(TokioSignalKind::hangup())?,
            user1: signal(TokioSignalKind::user_defined1())?,
        };

        info!("signal handlers installed: SIGTERM, SIGINT, SIGQUIT, SIGHUP, SIGUSR1");
        Ok(watch)
    }

    /// Waits for the next signal, including one buffered before this call.
    ///
    /// `biased` makes the priority explicit: a termination request wins over a
    /// reload when both are already pending, because shutting down is the
    /// conservative action. Each `recv` is cancel safe and the streams stay owned
    /// by the watch, so dropping this future loses nothing.
    ///
    /// Infallible by construction: `Signal::recv` wraps `RxFuture::recv` and
    /// always returns `Some(())`, so the select has no error case for a caller to
    /// act on. Tokio documents the `Option` as accidentally exposed and says it
    /// never yields `None` (`tokio-1.54.1/src/signal/unix.rs`, `Signal::recv`).
    pub async fn next(&mut self) -> SignalEvent {
        tokio::select! {
            biased;
            _ = self.terminate.recv() => SignalEvent::Quit(SignalKind::Terminate),
            _ = self.interrupt.recv() => SignalEvent::Quit(SignalKind::Interrupt),
            _ = self.quit.recv() => SignalEvent::Quit(SignalKind::Quit),
            _ = self.hangup.recv() => SignalEvent::Quit(SignalKind::Hangup),
            _ = self.user1.recv() => SignalEvent::User1,
        }
    }
}

/// Non-Linux platforms have no early handler installation: Ctrl-C is the only
/// supported signal and it is awaited directly.
#[cfg(not(target_os = "linux"))]
pub struct SignalWatch;

#[cfg(not(target_os = "linux"))]
impl SignalWatch {
    pub fn install() -> SysResult<Self> {
        Ok(Self)
    }

    pub async fn next(&mut self) -> SignalEvent {
        // A failed Ctrl-C registration has no better recovery than treating it as
        // the signal it was meant to deliver.
        let _ = tokio::signal::ctrl_c().await;
        SignalEvent::Quit(SignalKind::Interrupt)
    }
}

// The assertions below share one test on purpose: Tokio's signal registry is
// process-global and bound to the runtime that first installed a handler, so a
// second test runtime in the same binary cannot reliably receive these signals.
#[cfg(all(test, target_os = "linux"))]
mod signal_watch_tests {
    use super::{SignalEvent, SignalKind, SignalWatch};
    use std::time::Duration;

    fn raise(signal: libc::c_int) {
        unsafe {
            libc::raise(signal);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn signals_arriving_before_the_first_wait_are_delivered_not_fatal() {
        // Installing the watch replaces the default dispositions, which is the
        // whole point of installing it early.
        let mut watch = SignalWatch::install().expect("install signal handlers");

        // The window a hot-restart successor spends restoring state: handlers are
        // installed but nothing is polling them yet. Before #2715 a signal here
        // killed the process without a log line and left the mount dead.
        raise(libc::SIGUSR1);
        raise(libc::SIGTERM);

        // Stands in for the restore: the process must survive doing other work.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let first = tokio::time::timeout(Duration::from_secs(5), watch.next())
            .await
            .expect("a buffered signal must be delivered, not dropped");
        assert_eq!(first, SignalEvent::Quit(SignalKind::Terminate));

        let second = tokio::time::timeout(Duration::from_secs(5), watch.next())
            .await
            .expect("the SIGUSR1 raised during startup must still be delivered");
        assert_eq!(second, SignalEvent::User1);
    }
}
