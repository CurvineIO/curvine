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

use super::mock_ep::MockEp;
use super::region_backing::RegionBacking;
use crate::{RdmaError, RdmaResult};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

static NEXT_EP: AtomicU32 = AtomicU32::new(1);
static NEXT_REGION: AtomicU64 = AtomicU64::new(1);

pub(super) fn next_ep_id() -> u32 {
    NEXT_EP.fetch_add(1, Ordering::Relaxed)
}

pub(super) fn next_region_id() -> u64 {
    NEXT_REGION.fetch_add(1, Ordering::Relaxed)
}

pub(super) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
pub(super) struct MockShared {
    pub(super) eps: Mutex<HashMap<u32, Arc<MockEp>>>,
    pub(super) regions: Mutex<HashMap<u64, Arc<RegionBacking>>>,
    pub(super) conn: Mutex<()>,
}

impl MockShared {
    pub(super) fn ep(&self, id: u32) -> RdmaResult<Arc<MockEp>> {
        lock(&self.eps)
            .get(&id)
            .cloned()
            .ok_or(RdmaError::NotConnected)
    }

    pub(super) fn region(&self, id: u64) -> RdmaResult<Arc<RegionBacking>> {
        lock(&self.regions)
            .get(&id)
            .cloned()
            .ok_or_else(|| RdmaError::InvalidConfig(format!("region {id} is not registered")))
    }
}
