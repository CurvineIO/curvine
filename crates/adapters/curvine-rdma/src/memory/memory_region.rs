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

/// A registered memory region; the backing buffer must outlive it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryRegion {
    id: u64,
    addr: u64,
    len: usize,
    key: u64,
}

impl MemoryRegion {
    pub fn new(id: u64, addr: u64, len: usize, key: u64) -> RdmaResult<Self> {
        if len == 0 {
            return Err(RdmaError::InvalidConfig(
                "memory region length must be greater than zero".to_string(),
            ));
        }
        let len_u64 = u64::try_from(len).map_err(|_| {
            RdmaError::InvalidConfig("memory region length exceeds u64".to_string())
        })?;
        addr.checked_add(len_u64)
            .ok_or_else(|| RdmaError::InvalidConfig("memory region range overflow".to_string()))?;
        Ok(Self { id, addr, len, key })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn addr(&self) -> u64 {
        self.addr
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn key(&self) -> u64 {
        self.key
    }
}
