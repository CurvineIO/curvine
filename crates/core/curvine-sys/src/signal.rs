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
use futures::future::BoxFuture;
use futures::FutureExt;
use std::future::Future;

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

pub struct SignalWatch;

impl SignalWatch {
    fn signal_future(kind: SignalKind) -> SysResult<BoxFuture<'static, Option<()>>> {
        #[cfg(target_os = "linux")]
        {
            use tokio::signal::unix::{signal, SignalKind as TokioSignalKind};

            let tokio_kind = match kind {
                SignalKind::Hangup => TokioSignalKind::hangup(),
                SignalKind::Interrupt => TokioSignalKind::interrupt(),
                SignalKind::Quit => TokioSignalKind::quit(),
                SignalKind::Terminate => TokioSignalKind::terminate(),
                SignalKind::User1 => TokioSignalKind::user_defined1(),
                SignalKind::User2 => TokioSignalKind::user_defined2(),
            };

            let mut sig = signal(tokio_kind)?;
            Ok(async move { sig.recv().await }.boxed())
        }

        #[cfg(not(target_os = "linux"))]
        {
            match kind {
                SignalKind::Interrupt => {
                    let ctrl_c = tokio::signal::ctrl_c();
                    Ok(async move { ctrl_c.await.ok() }.boxed())
                }
                _ => {
                    sys_error!(
                        std::io::ErrorKind::Unsupported,
                        "signal {:?} not supported on non-Linux platforms",
                        kind
                    )
                }
            }
        }
    }

    pub async fn wait_one(target: SignalKind) -> SysResult<SignalKind> {
        let fut = Self::signal_future(target)?;
        match fut.await {
            Some(_) => Ok(target),
            None => sys_error!(std::io::ErrorKind::BrokenPipe, "signal stream closed"),
        }
    }

    /// Waits for one of the quit signals on a stream created here.
    ///
    /// Callers that must not miss a signal arriving during their own startup
    /// install the streams first and use [`QuitSignals::wait_quit`].
    pub async fn wait_quit() -> SysResult<SignalKind> {
        SignalGuard::install()?.split().0.wait_quit().await
    }
}

/// Registers the process-wide handlers for the signals that shape a session's
/// lifecycle, so they are caught from the moment the guard is installed.
///
/// A signal stream is only caught once it exists: a stream created lazily on
/// first poll leaves the whole window before that poll at the kernel's default
/// disposition, which kills the process without a log line and without
/// unmounting. A hot-reload successor spends that window in the master
/// handshake and the state restore, so it has to install the streams before its
/// startup work and poll them later ([`Self::split`]).
///
/// The window from `exec` to this call remains, and does not depend on the
/// startup work.
pub struct SignalGuard {
    #[cfg(target_os = "linux")]
    quit: QuitSignals,
    #[cfg(target_os = "linux")]
    user1: User1Signal,
}

impl SignalGuard {
    /// Installs every stream. Must be called inside a runtime context, which is
    /// where tokio registers its signal driver.
    pub fn install() -> SysResult<Self> {
        #[cfg(target_os = "linux")]
        {
            let quit = QuitSignals::install().map_err(|e| {
                std::io::Error::new(
                    e.kind(),
                    format!("failed to register quit signal handlers: {e}"),
                )
            })?;
            let user1 = User1Signal::install().map_err(|e| {
                std::io::Error::new(e.kind(), format!("failed to register SIGUSR1 handler: {e}"))
            })?;
            Ok(Self { quit, user1 })
        }

        #[cfg(not(target_os = "linux"))]
        {
            Ok(Self {})
        }
    }

    /// Hands out the installed streams, which queue what arrived since
    /// [`Self::install`] until they are polled.
    pub fn split(self) -> (QuitSignals, User1Signal) {
        #[cfg(target_os = "linux")]
        {
            (self.quit, self.user1)
        }

        #[cfg(not(target_os = "linux"))]
        {
            (QuitSignals, User1Signal)
        }
    }
}

/// The graceful-shutdown signals (`SIGTERM`, `SIGINT`, `SIGQUIT`, `SIGHUP`).
#[cfg(target_os = "linux")]
pub struct QuitSignals {
    terminate: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
    quit: tokio::signal::unix::Signal,
    hangup: tokio::signal::unix::Signal,
}

#[cfg(target_os = "linux")]
impl QuitSignals {
    fn install() -> SysResult<Self> {
        use tokio::signal::unix::{signal, SignalKind as TokioSignalKind};

        Ok(Self {
            terminate: signal(TokioSignalKind::terminate())?,
            interrupt: signal(TokioSignalKind::interrupt())?,
            quit: signal(TokioSignalKind::quit())?,
            hangup: signal(TokioSignalKind::hangup())?,
        })
    }

    /// Resolves with the first quit signal received since the stream was
    /// installed, including one that arrived before this call.
    pub async fn wait_quit(&mut self) -> SysResult<SignalKind> {
        let Self {
            terminate,
            interrupt,
            quit,
            hangup,
        } = self;

        let (kind, received) = tokio::select! {
            received = terminate.recv() => (SignalKind::Terminate, received),
            received = interrupt.recv() => (SignalKind::Interrupt, received),
            received = quit.recv() => (SignalKind::Quit, received),
            received = hangup.recv() => (SignalKind::Hangup, received),
        };

        match received {
            Some(_) => Ok(kind),
            None => sys_error!(std::io::ErrorKind::BrokenPipe, "signal stream closed"),
        }
    }
}

/// The reload signal (`SIGUSR1`).
#[cfg(target_os = "linux")]
pub struct User1Signal {
    user1: tokio::signal::unix::Signal,
}

#[cfg(target_os = "linux")]
impl User1Signal {
    fn install() -> SysResult<Self> {
        use tokio::signal::unix::{signal, SignalKind as TokioSignalKind};

        Ok(Self {
            user1: signal(TokioSignalKind::user_defined1())?,
        })
    }

    /// Resolves with `SIGUSR1` received since the stream was installed,
    /// including one that arrived before this call.
    pub async fn wait_user1(&mut self) -> SysResult<SignalKind> {
        match self.user1.recv().await {
            Some(_) => Ok(SignalKind::User1),
            None => sys_error!(std::io::ErrorKind::BrokenPipe, "signal stream closed"),
        }
    }
}

// Non-Linux platforms keep the previous behaviour: only Ctrl-C is caught, and
// asking for SIGUSR1 fails with `Unsupported` at the point of use.
#[cfg(not(target_os = "linux"))]
pub struct QuitSignals;

#[cfg(not(target_os = "linux"))]
impl QuitSignals {
    pub async fn wait_quit(&mut self) -> SysResult<SignalKind> {
        SignalWatch::wait_one(SignalKind::Interrupt).await
    }
}

#[cfg(not(target_os = "linux"))]
pub struct User1Signal;

#[cfg(not(target_os = "linux"))]
impl User1Signal {
    pub async fn wait_user1(&mut self) -> SysResult<SignalKind> {
        SignalWatch::wait_one(SignalKind::User1).await
    }
}

#[cfg(all(test, target_os = "linux"))]
mod signal_guard_tests {
    use super::{SignalGuard, SignalKind, SignalWatch};
    use std::time::Duration;

    /// Long enough for a queued signal to be delivered on a loaded CI host.
    const DELIVERY: Duration = Duration::from_secs(5);

    /// A stream that must stay shut resolves far sooner than this.
    const SILENCE: Duration = Duration::from_millis(200);

    fn send_to_self(signal: libc::c_int) {
        let rc = unsafe { libc::kill(libc::getpid(), signal) };
        assert_eq!(rc, 0, "kill(getpid(), {signal}) must succeed");
    }

    /// One test, because the OS handler is process wide: tests running in
    /// parallel in this binary would deliver each other's signals into every
    /// stream subscribed to the same signal.
    ///
    /// The regression under test is #2715: a signal that reached the process
    /// after the streams were installed but before they were first polled. A
    /// lazily installed stream leaves that window at the default action, which
    /// kills this process before any assertion runs.
    #[tokio::test]
    async fn signals_that_arrive_before_the_first_poll_are_queued() {
        let guard = SignalGuard::install().expect("install the signal handlers");
        send_to_self(libc::SIGTERM);
        let (mut quit, user1) = guard.split();

        let kind = tokio::time::timeout(DELIVERY, quit.wait_quit())
            .await
            .expect("a SIGTERM received before the first poll must be delivered")
            .expect("wait_quit must report the signal");
        assert_eq!(kind, SignalKind::Terminate);
        drop((quit, user1));

        // The reload signal takes the same path: it has to be queued for
        // `wait_user1` instead of killing a restoring successor.
        let guard = SignalGuard::install().expect("install the signal handlers");
        send_to_self(libc::SIGUSR1);
        let (mut quit, mut user1) = guard.split();

        let kind = tokio::time::timeout(DELIVERY, user1.wait_user1())
            .await
            .expect("a SIGUSR1 received before the first poll must be delivered")
            .expect("wait_user1 must report the signal");
        assert_eq!(kind, SignalKind::User1);

        // The streams stay separate: a reload must not be read as a shutdown.
        send_to_self(libc::SIGUSR1);
        let reload = tokio::time::timeout(DELIVERY, user1.wait_user1())
            .await
            .expect("SIGUSR1 must reach the reload stream")
            .expect("wait_user1 must report the signal");
        assert_eq!(reload, SignalKind::User1);
        assert!(
            tokio::time::timeout(SILENCE, quit.wait_quit())
                .await
                .is_err(),
            "SIGUSR1 must not resolve the quit stream"
        );
        drop((quit, user1));

        // Every quit signal is caught, not only SIGTERM.
        for (raw, expected) in [
            (libc::SIGINT, SignalKind::Interrupt),
            (libc::SIGQUIT, SignalKind::Quit),
            (libc::SIGHUP, SignalKind::Hangup),
        ] {
            let guard = SignalGuard::install().expect("install the signal handlers");
            send_to_self(raw);
            let (mut quit, user1) = guard.split();

            let kind = tokio::time::timeout(DELIVERY, quit.wait_quit())
                .await
                .expect("a queued quit signal must be delivered")
                .expect("wait_quit must report the signal");
            assert_eq!(kind, expected);
            drop((quit, user1));
        }

        // `SignalWatch::wait_quit` still installs its own streams on demand.
        let waiter = tokio::spawn(SignalWatch::wait_quit());
        // The spawned body registers the streams before it waits on them.
        tokio::time::sleep(Duration::from_millis(50)).await;
        send_to_self(libc::SIGTERM);

        let kind = tokio::time::timeout(DELIVERY, waiter)
            .await
            .expect("the on-demand wait must not hang")
            .expect("the waiting task must not panic")
            .expect("wait_quit must report the signal");
        assert_eq!(kind, SignalKind::Terminate);
    }
}
