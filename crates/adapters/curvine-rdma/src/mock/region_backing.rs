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

use super::mock_shared::lock;
use crate::{Access, RdmaError, RdmaResult};
use std::sync::Mutex;

pub(super) struct RegionBacking {
    ptr: *mut u8,
    len: usize,
    access: Access,
    closed: Mutex<bool>,
}

// SAFETY: raw memory access is serialized by the internal mutex; the owner
// keeps the buffer alive and unaliased until deregister.
unsafe impl Send for RegionBacking {}
unsafe impl Sync for RegionBacking {}

impl RegionBacking {
    pub(super) fn new(ptr: *mut u8, len: usize, access: Access) -> Self {
        Self {
            ptr,
            len,
            access,
            closed: Mutex::new(false),
        }
    }

    pub(super) fn close(&self) {
        *lock(&self.closed) = true;
    }

    pub(super) fn base(&self) -> u64 {
        self.ptr as u64
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn offset_of(&self, addr: u64) -> RdmaResult<usize> {
        addr.checked_sub(self.base())
            .map(|offset| offset as usize)
            .ok_or_else(|| RdmaError::InvalidConfig("remote address below region base".to_string()))
    }

    pub(super) fn check_access(&self, bit: u32) -> RdmaResult<()> {
        if self.access.contains(bit) {
            Ok(())
        } else {
            Err(RdmaError::PermissionDenied(format!(
                "region lacks access bit {bit}"
            )))
        }
    }

    pub(super) fn read(&self, offset: usize, dst: &mut [u8]) -> RdmaResult<()> {
        let closed = lock(&self.closed);
        if *closed {
            return Err(RdmaError::InvalidConfig(
                "region is deregistered".to_string(),
            ));
        }
        self.check_range(offset, dst.len(), "read")?;
        // SAFETY: registration keeps ptr..ptr+len valid until deregister, and
        // the state lock excludes close while the copy is in progress.
        unsafe {
            std::ptr::copy_nonoverlapping(self.ptr.add(offset), dst.as_mut_ptr(), dst.len());
        }
        Ok(())
    }

    pub(super) fn write(&self, offset: usize, src: &[u8]) -> RdmaResult<()> {
        let closed = lock(&self.closed);
        if *closed {
            return Err(RdmaError::InvalidConfig(
                "region is deregistered".to_string(),
            ));
        }
        self.check_range(offset, src.len(), "write")?;
        // SAFETY: registration keeps ptr..ptr+len valid until deregister, and
        // the state lock excludes close while the copy is in progress.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(offset), src.len());
        }
        Ok(())
    }

    pub(super) fn check_range(&self, offset: usize, len: usize, op: &str) -> RdmaResult<()> {
        let end = offset
            .checked_add(len)
            .ok_or_else(|| RdmaError::InvalidConfig("rma range overflow".to_string()))?;
        if end > self.len {
            return Err(RdmaError::InvalidConfig(format!(
                "rma {op} range exceeds region"
            )));
        }
        Ok(())
    }
}
