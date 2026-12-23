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

use super::JournalTicket;
use std::cell::Cell;

#[derive(Clone, Copy)]
enum ScopeState {
    Inactive,
    Active(u64),
}

thread_local! {
    static SCOPE: Cell<ScopeState> = const { Cell::new(ScopeState::Inactive) };
}

pub struct JournalWaitScope {
    prev: ScopeState,
}

impl JournalWaitScope {
    pub fn enter() -> Self {
        let prev = SCOPE.with(|slot| {
            let prev = slot.get();
            slot.set(ScopeState::Active(0));
            prev
        });
        Self { prev }
    }

    pub fn ticket(&self) -> Option<JournalTicket> {
        SCOPE.with(|slot| match slot.get() {
            ScopeState::Active(op_id) if op_id > 0 => Some(JournalTicket::new(op_id)),
            _ => None,
        })
    }

    pub fn record_op(op_id: u64) {
        SCOPE.with(|slot| {
            if let ScopeState::Active(max) = slot.get() {
                slot.set(ScopeState::Active(max.max(op_id)));
            }
        });
    }
}

impl Drop for JournalWaitScope {
    fn drop(&mut self) {
        SCOPE.set(self.prev);
    }
}
