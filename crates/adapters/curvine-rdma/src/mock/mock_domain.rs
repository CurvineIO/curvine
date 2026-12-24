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

use super::mock_endpoint::MockEndpoint;
use super::mock_ep::MockEp;
use super::mock_shared::{lock, MockShared};
use super::region_backing::RegionBacking;
use crate::Access;
use crate::MemoryRegion;
use crate::RdmaEndpoint;
use crate::{RdmaError, RdmaResult};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

/// In-process loopback domain.
#[derive(Default)]
pub struct MockDomain {
    pub(super) shared: Arc<MockShared>,
}

impl MockDomain {
    pub fn new() -> Self {
        Self {
            shared: Arc::new(MockShared::default()),
        }
    }

    /// # Safety
    ///
    /// The caller must keep the buffer alive and unaliased until the region
    /// is deregistered and all operations on it have completed.
    pub unsafe fn register(&self, buffer: &mut [u8], access: Access) -> RdmaResult<MemoryRegion> {
        if buffer.is_empty() {
            return Err(RdmaError::InvalidConfig(
                "registered buffer must not be empty".to_string(),
            ));
        }
        let id = self.shared.next_region.fetch_add(1, Ordering::Relaxed) + 1;
        let ptr = buffer.as_mut_ptr();
        let len = buffer.len();
        let backing = Arc::new(RegionBacking { ptr, len, access });
        lock(&self.shared.regions).insert(id, backing);
        Ok(MemoryRegion {
            id,
            addr: ptr as u64,
            len,
            key: id,
        })
    }

    pub fn deregister(&self, region: &MemoryRegion) -> RdmaResult<()> {
        lock(&self.shared.regions)
            .remove(&region.id)
            .map(|_| ())
            .ok_or_else(|| {
                RdmaError::InvalidConfig(format!("region {} is not registered", region.id))
            })
    }

    pub fn create_endpoint(
        &self,
        tx_depth: usize,
        rx_depth: usize,
    ) -> RdmaResult<Box<dyn RdmaEndpoint>> {
        if tx_depth == 0 || rx_depth == 0 {
            return Err(RdmaError::InvalidConfig(
                "endpoint queue depth must be greater than zero".to_string(),
            ));
        }
        let id = self.shared.next_ep.fetch_add(1, Ordering::Relaxed) + 1;
        let ep = Arc::new(MockEp {
            id,
            pending_recv: Mutex::new(VecDeque::new()),
            cq: Mutex::new(VecDeque::new()),
            pending_conn: Mutex::new(VecDeque::new()),
            remote: Mutex::new(None),
        });
        lock(&self.shared.eps).insert(id, ep.clone());
        Ok(Box::new(MockEndpoint {
            shared: self.shared.clone(),
            ep,
            tx_depth,
            rx_depth,
            tx_inflight: 0,
        }))
    }
}
