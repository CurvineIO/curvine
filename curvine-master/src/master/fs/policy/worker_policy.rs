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

use crate::master::fs::policy::ChooseContext;
use curvine_core_error::{CommonError, CommonResult};
use curvine_error::FsError;
use curvine_model::{WorkerAddress, WorkerInfo};
use indexmap::IndexMap;
use std::error::Error;
use std::fmt::{Display, Formatter};

/// Worker selection found no eligible worker: none is registered, or none is
/// left after the exclusion, weight and space filters.
///
/// Typed so a caller can tell this case apart from an internal selection
/// error (for example inconsistent weight state) without matching the
/// message. The message is kept exactly as `err_box!` would format it.
#[derive(Debug)]
pub struct NoAvailableWorker(String);

impl NoAvailableWorker {
    /// Wraps a message built with `err_msg!` as a selection error.
    pub fn err<T>(msg: String) -> CommonResult<T> {
        Err(Box::new(Self(msg)))
    }

    /// Maps a worker selection error to `FsError`: the no-worker case
    /// becomes `FsError::NoAvailableWorker`, any other error is converted
    /// unchanged (`FsError::Common`).
    pub fn into_fs_error(e: CommonError) -> FsError {
        if e.is::<Self>() {
            FsError::no_available_worker(e.to_string())
        } else {
            FsError::from(e)
        }
    }
}

impl Display for NoAvailableWorker {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Error for NoAvailableWorker {}

/// Worker selects a policy
pub trait WorkerPolicy: Send + Sync {
    /// Select multiple workers based on block information
    fn choose(
        &self,
        workers: &IndexMap<u32, WorkerInfo>,
        ctx: ChooseContext,
    ) -> CommonResult<Vec<WorkerAddress>>;

    /// Select a specified number of workers without relying on block information
    ///
    /// # Arguments
    /// * `count` - The number of workers to select, default is 1, minimum is 1
    fn choose_workers(
        &self,
        workers: &IndexMap<u32, WorkerInfo>,
        count: Option<usize>,
        exclude_workers: Vec<u32>,
    ) -> CommonResult<Vec<WorkerAddress>> {
        let ctx = ChooseContext::with_num(count.unwrap_or(1) as u16, 0, exclude_workers);
        self.choose(workers, ctx)
    }
}
