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

use crate::{RdmaError, RdmaResult};

/// The result of one posted operation, as reported by a completion queue.
#[derive(Debug)]
pub struct Completion {
    pub ctx: u64,
    pub result: RdmaResult<usize>,
}

impl Completion {
    pub fn ok(ctx: u64, transferred: usize) -> Self {
        Self {
            ctx,
            result: Ok(transferred),
        }
    }

    pub fn err(ctx: u64, error: RdmaError) -> Self {
        Self {
            ctx,
            result: Err(error),
        }
    }

    pub fn is_ok(&self) -> bool {
        self.result.is_ok()
    }

    pub fn transferred(&self) -> Option<usize> {
        self.result.as_ref().ok().copied()
    }
}
