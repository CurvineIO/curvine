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

use crate::AlignedBuffer;
use crate::BufferPool;
use crate::RdmaResult;

/// A [`BufferPool`] backed by plain aligned heap allocations.
#[derive(Debug, Clone)]
pub struct HeapBufferPool {
    buffer_size: usize,
}

impl HeapBufferPool {
    pub fn new(buffer_size: usize) -> Self {
        Self { buffer_size }
    }
}

impl BufferPool for HeapBufferPool {
    fn acquire(&self) -> RdmaResult<AlignedBuffer> {
        AlignedBuffer::new(self.buffer_size)
    }

    fn release(&self, buffer: AlignedBuffer) {
        drop(buffer);
    }
}
