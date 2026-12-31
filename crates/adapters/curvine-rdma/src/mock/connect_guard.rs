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

use super::mock_endpoint::flush_pending_recvs;
use super::mock_ep::MockEp;
use super::mock_shared::{lock, MockShared};
use std::sync::Arc;

pub(super) struct ConnectGuard {
    shared: Arc<MockShared>,
    ep: Arc<MockEp>,
    target_id: u32,
    armed: bool,
}

impl ConnectGuard {
    pub(super) fn new(shared: Arc<MockShared>, ep: Arc<MockEp>, target_id: u32) -> Self {
        Self {
            shared,
            ep,
            target_id,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ConnectGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _conn = lock(&self.shared.conn);
        {
            let mut state = lock(&self.ep.state);
            let was_connecting = state.connecting == Some(self.target_id);
            let was_connected = state.remote == Some(self.target_id);
            if !was_connecting && !was_connected {
                return;
            }
            if was_connecting {
                state.connecting = None;
            }
            if was_connected {
                state.remote = None;
                if !state.closed {
                    flush_pending_recvs(&mut state);
                }
            }
        }
        if let Ok(target) = self.shared.ep(self.target_id) {
            let mut target_state = lock(&target.state);
            target_state.pending_conn.retain(|id| *id != self.ep.id);
            if target_state.remote == Some(self.ep.id) {
                target_state.remote = None;
                if !target_state.closed {
                    flush_pending_recvs(&mut target_state);
                }
            }
        }
    }
}
