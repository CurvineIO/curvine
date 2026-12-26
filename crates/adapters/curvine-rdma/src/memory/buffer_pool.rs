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
use crate::RdmaResult;

/// Allocates and recycles aligned buffers for the transport data path.
pub trait BufferPool: Send + Sync + 'static {
    fn acquire(&self) -> RdmaResult<AlignedBuffer>;

    fn release(&self, buffer: AlignedBuffer);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecyclingPool {
        free: Mutex<Vec<AlignedBuffer>>,
    }

    impl BufferPool for RecyclingPool {
        fn acquire(&self) -> RdmaResult<AlignedBuffer> {
            if let Some(buffer) = self.free.lock().unwrap().pop() {
                Ok(buffer)
            } else {
                AlignedBuffer::new(64)
            }
        }

        fn release(&self, buffer: AlignedBuffer) {
            self.free.lock().unwrap().push(buffer);
        }
    }

    #[test]
    fn release_lets_a_pool_recycle_buffers() {
        let pool: Box<dyn BufferPool> = Box::new(RecyclingPool::default());
        let buffer = pool.acquire().unwrap();
        let ptr = buffer.as_ptr();
        pool.release(buffer);
        let reused = pool.acquire().unwrap();
        assert_eq!(reused.as_ptr(), ptr);
        pool.release(reused);
    }
}
