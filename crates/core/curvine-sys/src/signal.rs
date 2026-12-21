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

use crate::SysResult;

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

/// Signal receivers registered before the FUSE daemon does any startup work.
///
/// A signal stream is only caught once it exists: a stream created lazily on
/// first poll leaves SIGTERM/SIGINT/SIGQUIT/SIGHUP and SIGUSR1 at their default
/// dispositions until then, which terminates the process without a log line and
/// without unmounting (#2715). A hot-restart successor spends that window on
/// the master handshake and the state restore, so `run_mount` installs this
/// guard at the start of the runtime and hands it to
/// `FuseSession::run_with_signals`: a signal that arrives during startup is
/// queued in the pre-created receivers and handled like one that arrives
/// afterwards.
///
/// Must be called inside a running tokio runtime, which is where `signal()`
/// registers the process-wide handler (`signal()` fails with `io::Error`
/// outside one). Installing it again is harmless: each call adds receivers that
/// all observe the same process-wide registration.
pub struct SignalGuard {
    quit: QuitSignals,
    user1: User1Signal,
}

/// Pre-created receivers for SIGTERM/SIGINT/SIGQUIT/SIGHUP; resolves to the
/// first signal seen.
pub struct QuitSignals {
    #[cfg(target_os = "linux")]
    receivers: Vec<(SignalKind, tokio::signal::unix::Signal)>,
}

/// Pre-created receiver for SIGUSR1, the hot-reload trigger.
pub struct User1Signal {
    #[cfg(target_os = "linux")]
    receiver: tokio::signal::unix::Signal,
}

impl SignalGuard {
    /// Register the signal handlers used by the FUSE daemon.
    pub fn install() -> SysResult<Self> {
        Ok(Self {
            quit: QuitSignals::install()?,
            user1: User1Signal::install()?,
        })
    }

    /// Split into the two arms `FuseSession::run_with_signals` selects on. The
    /// parts own their receivers, so the `select!` arms borrow disjoint values.
    pub fn split(self) -> (QuitSignals, User1Signal) {
        (self.quit, self.user1)
    }
}

impl QuitSignals {
    #[cfg(target_os = "linux")]
    fn install() -> SysResult<Self> {
        use tokio::signal::unix::{signal, SignalKind as TokioSignalKind};
        let kinds = [
            (SignalKind::Terminate, TokioSignalKind::terminate()),
            (SignalKind::Interrupt, TokioSignalKind::interrupt()),
            (SignalKind::Quit, TokioSignalKind::quit()),
            (SignalKind::Hangup, TokioSignalKind::hangup()),
        ];
        let mut receivers = Vec::with_capacity(kinds.len());
        for (kind, tokio_kind) in kinds {
            receivers.push((kind, signal(tokio_kind)?));
        }
        Ok(Self { receivers })
    }

    #[cfg(not(target_os = "linux"))]
    fn install() -> SysResult<Self> {
        Ok(Self {})
    }

    /// Resolves to the first quit signal received since
    /// [`SignalGuard::install`], including one that arrived before this call.
    /// A stream closed by the runtime shutdown reports `BrokenPipe` rather than
    /// a signal that never arrived.
    pub async fn wait_quit(&mut self) -> SysResult<SignalKind> {
        #[cfg(target_os = "linux")]
        {
            use futures::future::select_all;
            use futures::FutureExt;

            let futures: Vec<_> = self
                .receivers
                .iter_mut()
                .map(|(kind, receiver)| {
                    receiver
                        .recv()
                        .map(move |received| (*kind, received))
                        .boxed()
                })
                .collect();
            let ((kind, received), _, _) = select_all(futures).await;
            match received {
                Some(()) => Ok(kind),
                None => sys_error!(std::io::ErrorKind::BrokenPipe, "signal stream closed"),
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            match tokio::signal::ctrl_c().await {
                Ok(()) => Ok(SignalKind::Interrupt),
                Err(e) => sys_error!(e),
            }
        }
    }
}

impl User1Signal {
    #[cfg(target_os = "linux")]
    fn install() -> SysResult<Self> {
        use tokio::signal::unix::{signal, SignalKind as TokioSignalKind};
        Ok(Self {
            receiver: signal(TokioSignalKind::user_defined1())?,
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn install() -> SysResult<Self> {
        Ok(Self {})
    }

    /// Resolves with `SIGUSR1` received since [`SignalGuard::install`],
    /// including one that arrived before this call.
    pub async fn wait_user1(&mut self) -> SysResult<SignalKind> {
        #[cfg(target_os = "linux")]
        {
            match self.receiver.recv().await {
                Some(()) => Ok(SignalKind::User1),
                None => sys_error!(std::io::ErrorKind::BrokenPipe, "signal stream closed"),
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            sys_error!(
                std::io::ErrorKind::Unsupported,
                "signal {:?} not supported on non-Linux platforms",
                SignalKind::User1
            )
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    /// A signal delivered after `install()` but before the receivers are first
    /// awaited must be queued and observed, not keep its default disposition
    /// (which for SIGUSR1/SIGTERM terminates the process, #2715).
    #[tokio::test]
    async fn signal_guard_queues_a_signal_sent_before_the_first_recv() {
        let guard = SignalGuard::install().unwrap();
        let (mut _quit, mut user1) = guard.split();

        unsafe { libc::kill(libc::getpid(), libc::SIGUSR1) };

        let kind = tokio::time::timeout(std::time::Duration::from_secs(5), user1.wait_user1())
            .await
            .expect("SIGUSR1 was not observed")
            .unwrap();
        assert_eq!(kind, SignalKind::User1);
    }

    #[tokio::test]
    async fn signal_guard_routes_a_terminate_signal_to_the_quit_arm() {
        let guard = SignalGuard::install().unwrap();
        let (mut quit, mut _user1) = guard.split();

        unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };

        let kind = tokio::time::timeout(std::time::Duration::from_secs(5), quit.wait_quit())
            .await
            .expect("SIGTERM was not observed")
            .unwrap();
        assert_eq!(kind, SignalKind::Terminate);
    }
}
