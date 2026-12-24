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
use std::alloc::{alloc_zeroed, dealloc, Layout};
use std::ptr::NonNull;

/// A page-aligned heap buffer.
pub struct AlignedBuffer {
    ptr: NonNull<u8>,
    len: usize,
    align: usize,
}

// The buffer is exclusively owned; sending it across threads only moves the
// ownership, which is sound.
unsafe impl Send for AlignedBuffer {}

const DEFAULT_ALIGN: usize = 4096;

impl AlignedBuffer {
    pub fn new(len: usize) -> RdmaResult<Self> {
        Self::with_align(len, DEFAULT_ALIGN)
    }

    fn with_align(len: usize, align: usize) -> RdmaResult<Self> {
        if len == 0 {
            return Err(RdmaError::InvalidConfig(
                "aligned buffer length must be greater than zero".to_string(),
            ));
        }
        if !align.is_power_of_two() {
            return Err(RdmaError::InvalidConfig(format!(
                "alignment {align} is not a power of two"
            )));
        }
        let layout = Layout::from_size_align(len, align)
            .map_err(|e| RdmaError::InvalidConfig(format!("invalid buffer layout: {e}")))?;

        // SAFETY: `layout` has a non-zero size (checked above), as required by
        // `std::alloc::alloc_zeroed`. A null result is handled as an error.
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw).ok_or_else(|| {
            RdmaError::Memory(format!("failed to allocate {len} bytes (align {align})"))
        })?;
        Ok(Self { ptr, len, align })
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the allocation covers `len` bytes and is not aliased mutably.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: the allocation covers `len` bytes and `&mut self` guarantees
        // exclusive access for the returned borrow.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(self.len, self.align)
            .expect("aligned buffer layout must stay valid for deallocation");
        // SAFETY: `ptr` was allocated with the same layout and is freed once.
        unsafe { dealloc(self.ptr.as_ptr(), layout) };
    }
}

#[cfg(test)]
mod tests {
    use super::AlignedBuffer;

    #[test]
    fn new_buffer_is_zero_initialized() {
        let buffer = AlignedBuffer::new(4096).unwrap();
        assert!(!buffer.is_empty());
        assert!(buffer.as_slice().iter().all(|&byte| byte == 0));
    }
}
