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

//! Non-Linux stub so workspace builds on macOS compile cleanly without `libibverbs.so.1`.

use crate::config::VerbsConfig;
use curvine_rdma::{
    BackendKind, BackendProbeReport, EndpointSide, MemKind, RailInfo, RdmaBackend, RdmaError,
    RdmaPendingEndpoint, RdmaResult, RegisteredMr,
};
use std::sync::Arc;

/// Stub `RdmaBackend` on non-Linux hosts returning [`RdmaError::NoDevice`].
pub struct VerbsBackend;

impl VerbsBackend {
    pub fn new(_config: VerbsConfig) -> RdmaResult<Self> {
        Err(RdmaError::NoDevice(
            "verbs RDMA backend is only supported on Linux".to_string(),
        ))
    }

    pub fn probe_environment(_config: &VerbsConfig) -> RdmaResult<BackendProbeReport> {
        Err(RdmaError::NoDevice(
            "verbs RDMA backend is only supported on Linux".to_string(),
        ))
    }
}

impl RdmaBackend for VerbsBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Verbs
    }

    fn name(&self) -> &str {
        "verbs"
    }

    fn rails(&self) -> &[RailInfo] {
        &[]
    }

    fn probe(&self) -> RdmaResult<BackendProbeReport> {
        Err(RdmaError::NoDevice(
            "verbs RDMA backend is only supported on Linux".to_string(),
        ))
    }

    unsafe fn register_mr(
        &self,
        _rail_index: u32,
        _addr: *mut u8,
        _len: usize,
        _mem_kind: MemKind,
    ) -> RdmaResult<Arc<dyn RegisteredMr>> {
        Err(RdmaError::NoDevice(
            "verbs RDMA backend is only supported on Linux".to_string(),
        ))
    }

    fn prepare_endpoint(
        &self,
        _rail_index: u32,
        _side: EndpointSide,
    ) -> RdmaResult<Box<dyn RdmaPendingEndpoint>> {
        Err(RdmaError::NoDevice(
            "verbs RDMA backend is only supported on Linux".to_string(),
        ))
    }
}
