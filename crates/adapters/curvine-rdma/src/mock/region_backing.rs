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

use crate::{Access, RdmaError, RdmaResult};

pub(super) struct RegionBacking {
    pub(super) ptr: *mut u8,
    pub(super) len: usize,
    pub(super) access: Access,
}

// SAFETY: registered memory is addressed by pointer; the owner keeps the
// buffer alive and synchronizes access until deregister.
unsafe impl Send for RegionBacking {}
unsafe impl Sync for RegionBacking {}

impl RegionBacking {
    pub(super) fn base(&self) -> u64 {
        self.ptr as u64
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
        self.check_range(offset, dst.len(), "read")?;
        // SAFETY: registration keeps ptr..ptr+len valid until deregister.
        unsafe {
            std::ptr::copy_nonoverlapping(self.ptr.add(offset), dst.as_mut_ptr(), dst.len());
        }
        Ok(())
    }

    pub(super) fn write(&self, offset: usize, src: &[u8]) -> RdmaResult<()> {
        self.check_range(offset, src.len(), "write")?;
        // SAFETY: registration keeps ptr..ptr+len valid until deregister.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(offset), src.len());
        }
        Ok(())
    }

    fn check_range(&self, offset: usize, len: usize, op: &str) -> RdmaResult<()> {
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
