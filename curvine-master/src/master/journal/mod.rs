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

mod commit_tracker;
pub(crate) use self::commit_tracker::CommitTracker;

mod journal_writer;
pub use self::journal_writer::{JournalRecord, JournalWriter};

mod preflush_trigger;
pub(crate) use self::preflush_trigger::PreflushTrigger;

mod snapshot_manager;
pub(crate) use self::snapshot_manager::SnapshotManager;

mod journal_loader;
pub use self::journal_loader::JournalLoader;

mod journal_applier;
pub use self::journal_applier::JournalApplier;

mod entry;
pub use self::entry::*;

mod journal_store;
pub use self::journal_store::JournalStore;

mod journal_system;
pub use self::journal_system::JournalSystem;

mod sender_task;
pub use self::sender_task::SenderTask;

mod ufs_loader;
pub(crate) use self::ufs_loader::master_transfer_client;
pub use self::ufs_loader::UfsLoader;

pub(crate) mod confirm;
pub use self::confirm::{JournalConfirm, JournalTicket};

#[cfg(test)]
#[path = "tests/journal_entry_compat_test.rs"]
mod journal_entry_compat_test;

#[cfg(test)]
#[path = "tests/journal_entry_proto_test.rs"]
mod journal_entry_proto_test;
pub mod openraft;
