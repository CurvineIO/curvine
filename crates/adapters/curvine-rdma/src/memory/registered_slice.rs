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

use crate::MemoryRegion;
use crate::{RdmaError, RdmaResult};

/// A sub-range of a local [`MemoryRegion`] used as a source/target of a queue op.
#[derive(Debug, Clone, Copy)]
pub struct RegisteredSlice<'a> {
    pub region: &'a MemoryRegion,
    pub offset: usize,
    pub len: usize,
}

impl<'a> RegisteredSlice<'a> {
    pub fn new(region: &'a MemoryRegion, offset: usize, len: usize) -> RdmaResult<Self> {
        let end = offset.checked_add(len).ok_or_else(|| {
            RdmaError::InvalidConfig("registered slice range overflow".to_string())
        })?;
        if end > region.len {
            return Err(RdmaError::InvalidConfig(format!(
                "registered slice {}..{} exceeds region length {}",
                offset, end, region.len
            )));
        }
        Ok(Self {
            region,
            offset,
            len,
        })
    }

    pub fn addr(&self) -> u64 {
        self.region.addr + self.offset as u64
    }
}
