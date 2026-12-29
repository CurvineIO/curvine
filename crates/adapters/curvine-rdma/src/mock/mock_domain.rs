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

use super::ep_state::EpState;
use super::mock_endpoint::MockEndpoint;
use super::mock_ep::MockEp;
use super::mock_shared::{lock, next_ep_id, next_region_id, MockShared};
use super::region_backing::RegionBacking;
use crate::Access;
use crate::MemoryRegion;
use crate::RdmaEndpoint;
use crate::{RdmaError, RdmaResult};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// In-process loopback domain.
#[derive(Default)]
pub struct MockDomain {
    pub(super) shared: Arc<MockShared>,
}

impl MockDomain {
    pub fn new() -> Self {
        Self::default()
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
        let id = next_region_id();
        let ptr = buffer.as_mut_ptr();
        let len = buffer.len();
        let backing = Arc::new(RegionBacking::new(ptr, len, access));
        lock(&self.shared.regions).insert(id, backing);
        Ok(MemoryRegion {
            id,
            addr: ptr as u64,
            len,
            key: id,
        })
    }

    pub fn deregister(&self, region: &MemoryRegion) -> RdmaResult<()> {
        let backing = lock(&self.shared.regions)
            .remove(&region.id)
            .ok_or_else(|| {
                RdmaError::InvalidConfig(format!("region {} is not registered", region.id))
            })?;
        backing.close();
        Ok(())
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
        let id = next_ep_id();
        let ep = Arc::new(MockEp {
            id,
            state: Mutex::new(EpState::default()),
            accept_notify: Notify::new(),
            connect_notify: Notify::new(),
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
