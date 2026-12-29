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

use super::cq_entry::CqEntry;
use super::pending_recv::PendingRecv;
use std::collections::VecDeque;

#[derive(Default)]
pub(super) struct EpState {
    pub(super) pending_recv: VecDeque<PendingRecv>,
    pub(super) cq: VecDeque<CqEntry>,
    pub(super) pending_conn: VecDeque<u32>,
    pub(super) connecting: Option<u32>,
    pub(super) remote: Option<u32>,
    pub(super) rx_outstanding: usize,
    pub(super) closed: bool,
}
