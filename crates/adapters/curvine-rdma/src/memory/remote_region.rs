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
use crate::RdmaResult;
use crate::RegisteredSlice;

/// The description a peer needs to issue an RMA against a remote region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteRegion {
    pub addr: u64,
    pub len: usize,
    pub key: u64,
}

impl RemoteRegion {
    pub fn from_local(region: &MemoryRegion, offset: usize, len: usize) -> RdmaResult<Self> {
        let slice = RegisteredSlice::new(region, offset, len)?;
        Ok(Self {
            addr: slice.addr(),
            len,
            key: region.key,
        })
    }
}
