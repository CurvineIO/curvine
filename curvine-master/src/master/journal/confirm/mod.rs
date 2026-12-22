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

mod journal_confirm;
pub use journal_confirm::JournalConfirm;

mod journal_wait_scope;
pub(crate) use journal_wait_scope::JournalWaitScope;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ConfirmedWatermark {
    pub op_id: u64,
    pub closed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalTicket(u64);

impl JournalTicket {
    pub fn new(op_id: u64) -> Self {
        Self(op_id)
    }

    pub fn op_id(self) -> u64 {
        self.0
    }
}
