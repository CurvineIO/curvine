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

use curvine_core_error::CommonResult;
use curvine_runtime::sync::{StateCtl, StateListener, StateMonitor};
use num_enum::{FromPrimitive, IntoPrimitive};

#[repr(i8)]
#[derive(PartialEq, PartialOrd, Debug, Clone, Copy, IntoPrimitive, FromPrimitive)]
pub enum ServerState {
    #[num_enum(default)]
    Init = 0,

    // The service is running, such as tcp bind has been completed.
    Running = 1,

    // The service is in shutdown state, not accepting new requests, is cleaning up resources and processing unfinished tasks.
    Shutdown = 2,

    // The service has been executed to the last line and the service has stopped.
    Stop = 3,
}

// Asynchronous task status monitor.
pub struct ServerMonitor(StateMonitor);

impl ServerMonitor {
    pub fn new() -> Self {
        Self(StateMonitor::new(ServerState::Init.into()))
    }

    pub fn advance_running(&self) {
        self.0.advance_state(ServerState::Running, true);
    }

    pub fn advance_shutdown(&self) {
        self.0.advance_state(ServerState::Shutdown, true);
    }

    pub fn advance_stop(&self) {
        self.0.advance_state(ServerState::Stop, true);
    }

    pub fn new_listener(&self) -> ServerStateListener {
        ServerStateListener(self.0.new_listener())
    }

    pub fn read_ctl(&self) -> StateCtl {
        self.0.read_ctl()
    }
}

impl Default for ServerMonitor {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ServerStateListener(StateListener);

impl ServerStateListener {
    pub async fn wait_running(&mut self) -> CommonResult<()> {
        self.0.wait_state(ServerState::Running).await
    }

    pub async fn wait_shutdown(&mut self) -> CommonResult<()> {
        self.0.wait_progress(ServerState::Shutdown).await
    }

    pub async fn wait_stop(&mut self) -> CommonResult<()> {
        self.0.wait_state(ServerState::Stop).await
    }

    /// Wait until the server reaches Running, or fail fast if it shuts down before binding.
    pub async fn wait_startup(&mut self) -> CommonResult<()> {
        let running: i8 = ServerState::Running.into();
        let shutdown: i8 = ServerState::Shutdown.into();

        if self.0.current() == running {
            return Ok(());
        }
        if self.0.current() >= shutdown {
            return err_box!("server failed to start");
        }

        loop {
            let state = self.0.next_state().await?;
            if state == running {
                return Ok(());
            }
            if state >= shutdown {
                return err_box!("server failed to start");
            }
            if self.0.current() == running {
                return Ok(());
            }
            if self.0.current() >= shutdown {
                return err_box!("server failed to start");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
    use std::time::Duration;

    #[test]
    fn wait_startup_fails_when_shutdown_before_running() {
        let monitor = ServerMonitor::new();
        let mut listener = monitor.new_listener();
        let rt = AsyncRuntime::single();

        rt.block_on(async {
            monitor.advance_shutdown();
            monitor.advance_stop();
            assert!(listener.wait_startup().await.is_err());
        });
    }

    #[test]
    fn wait_startup_succeeds_when_running() {
        let monitor = ServerMonitor::new();
        let mut listener = monitor.new_listener();
        let rt = AsyncRuntime::single();

        rt.block_on(async {
            monitor.advance_running();
            listener.wait_startup().await.unwrap();
        });
    }

    #[tokio::test]
    async fn wait_shutdown_succeeds_when_shutdown() {
        let monitor = ServerMonitor::new();
        let mut listener = monitor.new_listener();
        monitor.advance_shutdown();

        tokio::time::timeout(Duration::from_secs(2), listener.wait_shutdown())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn wait_shutdown_succeeds_after_stop() {
        let monitor = ServerMonitor::new();
        let mut listener = monitor.new_listener();
        monitor.advance_running();
        monitor.advance_shutdown();
        monitor.advance_stop();

        tokio::time::timeout(Duration::from_secs(2), listener.wait_shutdown())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn wait_shutdown_succeeds_after_stop_and_monitor_drop() {
        let monitor = ServerMonitor::new();
        let mut listener = monitor.new_listener();
        monitor.advance_running();
        monitor.advance_shutdown();
        monitor.advance_stop();
        drop(monitor);

        tokio::time::timeout(Duration::from_secs(2), listener.wait_shutdown())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn wait_shutdown_pending_listener_survives_overwritten_notification() {
        let monitor = ServerMonitor::new();
        monitor.advance_running();
        let mut listener = monitor.new_listener();
        let wait = listener.wait_shutdown();
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());

        monitor.advance_shutdown();
        monitor.advance_stop();
        drop(monitor);

        tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn wait_shutdown_fails_when_channel_closes_before_shutdown() {
        for state in [ServerState::Init, ServerState::Running] {
            let monitor = ServerMonitor::new();
            if state == ServerState::Running {
                monitor.advance_running();
            }
            let mut listener = monitor.new_listener();
            drop(monitor);

            let result = tokio::time::timeout(Duration::from_secs(2), listener.wait_shutdown())
                .await
                .unwrap();
            assert!(
                result.is_err(),
                "shutdown unexpectedly succeeded at {state:?}"
            );
        }
    }

    #[tokio::test]
    async fn wait_shutdown_pending_listener_fails_on_early_channel_close() {
        let monitor = ServerMonitor::new();
        monitor.advance_running();
        let mut listener = monitor.new_listener();
        let wait = listener.wait_shutdown();
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
        drop(monitor);

        let result = tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn wait_stop_succeeds_after_stop_and_monitor_drop() {
        let monitor = ServerMonitor::new();
        let mut listener = monitor.new_listener();
        monitor.advance_shutdown();
        monitor.advance_stop();
        drop(monitor);

        tokio::time::timeout(Duration::from_secs(2), listener.wait_stop())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn wait_startup_fails_after_stop_and_monitor_drop() {
        let monitor = ServerMonitor::new();
        let mut listener = monitor.new_listener();
        monitor.advance_shutdown();
        monitor.advance_stop();
        drop(monitor);

        let result = tokio::time::timeout(Duration::from_secs(2), listener.wait_startup())
            .await
            .unwrap();
        assert!(result.is_err());
    }
}
