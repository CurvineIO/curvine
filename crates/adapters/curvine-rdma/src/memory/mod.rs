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

mod aligned_buffer;
mod buffer_pool;
mod heap_buffer_pool;
mod memory_region;
mod registered_slice;
mod remote_region;

pub use aligned_buffer::AlignedBuffer;
pub use buffer_pool::BufferPool;
pub use heap_buffer_pool::HeapBufferPool;
pub use memory_region::MemoryRegion;
pub use registered_slice::RegisteredSlice;
pub use remote_region::RemoteRegion;
