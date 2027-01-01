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
use crate::RdmaError;
use crate::RdmaResult;
use crate::RegisteredSlice;

/// The description a peer needs to issue an RMA against a remote region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteRegion {
    addr: u64,
    len: usize,
    key: u64,
}

impl RemoteRegion {
    pub fn new(addr: u64, len: usize, key: u64) -> RdmaResult<Self> {
        let len_u64 = u64::try_from(len).map_err(|_| {
            RdmaError::InvalidConfig("remote region length exceeds u64".to_string())
        })?;
        addr.checked_add(len_u64)
            .ok_or_else(|| RdmaError::InvalidConfig("remote region range overflow".to_string()))?;
        Ok(Self { addr, len, key })
    }

    pub fn from_local(region: &MemoryRegion, offset: usize, len: usize) -> RdmaResult<Self> {
        let slice = RegisteredSlice::new(region, offset, len)?;
        Ok(Self {
            addr: slice.addr()?,
            len,
            key: region.key(),
        })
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
