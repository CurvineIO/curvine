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

/// A validated sub-range of a local [`MemoryRegion`] used as a source or target of a queue op.
#[derive(Debug, Clone, Copy)]
pub struct RegisteredSlice<'a> {
    region: &'a MemoryRegion,
    offset: usize,
    len: usize,
}

impl<'a> RegisteredSlice<'a> {
    pub fn new(region: &'a MemoryRegion, offset: usize, len: usize) -> RdmaResult<Self> {
        let end = offset.checked_add(len).ok_or_else(|| {
            RdmaError::InvalidConfig("registered slice range overflow".to_string())
        })?;
        if end > region.len() {
            return Err(RdmaError::InvalidConfig(format!(
                "registered slice {}..{} exceeds region length {}",
                offset,
                end,
                region.len()
            )));
        }
        Ok(Self {
            region,
            offset,
            len,
        })
    }

    pub fn region(&self) -> &'a MemoryRegion {
        self.region
    }

    pub fn offset(&self) -> usize {
        self.offset
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn addr(&self) -> RdmaResult<u64> {
        let offset = u64::try_from(self.offset).map_err(|_| {
            RdmaError::InvalidConfig("registered slice offset exceeds u64".to_string())
        })?;
        self.region.addr().checked_add(offset).ok_or_else(|| {
            RdmaError::InvalidConfig("registered slice address overflow".to_string())
        })
    }
}
