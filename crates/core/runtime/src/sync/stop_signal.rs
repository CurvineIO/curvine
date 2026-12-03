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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

/// A one-shot stop request shared between a server and everything that has to
/// stop with it.
///
/// Clones observe the same request, so a component started after the request
/// reports "stopped" immediately instead of waiting for a wakeup that already
/// happened.
#[derive(Clone, Default)]
pub struct StopSignal(Arc<StopInner>);

#[derive(Default)]
struct StopInner {
    stopped: AtomicBool,
    notify: Notify,
}

impl StopSignal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests the stop, waking every waiter. Idempotent.
    pub fn stop(&self) {
        self.0.stopped.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
    }

    pub fn is_stopped(&self) -> bool {
        self.0.stopped.load(Ordering::SeqCst)
    }

    /// Resolves once a stop has been requested, including when it already was.
    ///
    /// The waiter is registered before the flag is read, so a `stop` racing
    /// this call cannot be missed: `notify_waiters` keeps no permit for
    /// listeners that arrive later.
    pub async fn wait(&self) {
        let notified = self.0.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_stopped() {
            return;
        }
        notified.await;
    }
}

#[cfg(test)]
mod tests {
    use super::StopSignal;
    use crate::runtime::{AsyncRuntime, RpcRuntime};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::timeout;

    /// A wait that should return; if the signal is lost the test fails here
    /// instead of holding the build job until its timeout.
    const RETURNS_WITHIN: Duration = Duration::from_secs(5);

    #[test]
    fn wait_returns_when_the_stop_arrives_later() {
        let signal = StopSignal::new();
        let waiter = signal.clone();
        let handle = std::thread::spawn(move || {
            AsyncRuntime::single().block_on(async move {
                timeout(RETURNS_WITHIN, waiter.wait())
                    .await
                    .expect("wait did not observe the stop")
            })
        });
        // Give the waiter time to park before the stop is sent.
        std::thread::sleep(Duration::from_millis(50));
        signal.stop();
        handle.join().expect("waiter panicked");
        assert!(signal.is_stopped());
    }

    /// The stop arrives before `wait` is called: the value must not block on a
    /// notification that has already been sent.
    #[test]
    fn wait_returns_when_the_stop_already_happened() {
        let signal = StopSignal::new();
        signal.stop();
        AsyncRuntime::single().block_on(async {
            timeout(RETURNS_WITHIN, signal.wait())
                .await
                .expect("wait blocked although the stop was already requested")
        });
    }

    #[test]
    fn stop_is_idempotent_and_reaches_every_clone() {
        let signal = StopSignal::new();
        let clone = signal.clone();
        assert!(!clone.is_stopped());
        signal.stop();
        signal.stop();
        assert!(clone.is_stopped());
    }

    #[test]
    fn an_unstopped_signal_does_not_wake_the_waiter() {
        let signal = StopSignal::new();
        let waiter = signal.clone();
        let joined = std::thread::spawn(move || {
            AsyncRuntime::single()
                .block_on(async move { timeout(Duration::from_millis(200), waiter.wait()).await })
        })
        .join()
        .expect("waiter panicked");
        assert!(joined.is_err(), "wait returned without a stop request");
    }

    #[test]
    fn wait_sees_a_stop_from_another_thread() {
        let signal = StopSignal::new();
        let stopper = signal.clone();
        let started = Arc::new(AtomicBool::new(false));
        let observed = started.clone();
        let handle = std::thread::spawn(move || {
            AsyncRuntime::single().block_on(async move {
                observed.store(true, Ordering::SeqCst);
                timeout(RETURNS_WITHIN, signal.wait())
                    .await
                    .expect("cross-thread stop was not observed")
            })
        });
        while !started.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        stopper.stop();
        handle.join().expect("waiter panicked");
    }
}
