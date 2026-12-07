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

//! Worker side data loading module
//! Responsible for loading data from external storage systems (such as S3) to local storage

mod transfer_task_runner;
pub use self::transfer_task_runner::TransferTaskRunner;

mod plugin;
pub use self::plugin::{
    JobExecutor, JobFuture, JobPlugin, ResourceClass, TaskExecCtx, TaskExecution, TaskOutcome,
    TaskTerminalReport,
};

mod registry;
pub use self::registry::JobRegistry;

mod envelope;
pub use self::envelope::TaskEnvelope;

mod transfer_plugin;
pub use self::transfer_plugin::TransferPlugin;

mod resync_plugin;
pub use self::resync_plugin::ResyncPlugin;

mod task_manager;
pub use self::task_manager::TaskManager;

pub mod inflight_gate;
pub use self::inflight_gate::{InflightBytesGate, ProbePolicy};

mod task_store;
pub use self::task_store::TaskStore;

mod task_context;
pub use self::task_context::TaskContext;

mod progress_reporter;
pub use self::progress_reporter::ProgressReporter;

mod terminal_recovery;
mod terminal_report;
