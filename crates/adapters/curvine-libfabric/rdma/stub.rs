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

use curvine_rdma::{RdmaEndpoint, RdmaError, RdmaResult, RegisteredSlice, RemoteRegion};
use std::marker::PhantomData;

#[derive(Debug)]
pub struct LibfabricDomain {
    _private: (),
}

impl LibfabricDomain {
    pub fn open() -> RdmaResult<Self> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    pub fn open_with_node(_node: &str) -> RdmaResult<Self> {
        Self::open()
    }

    /// # Safety
    ///
    /// The caller must keep the buffer alive and unaliased until the region
    /// is deregistered and all operations on it have completed.
    pub unsafe fn register(
        &self,
        _buffer: &mut [u8],
        _access: curvine_rdma::Access,
    ) -> RdmaResult<curvine_rdma::MemoryRegion> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    pub fn deregister(&self, _region: &curvine_rdma::MemoryRegion) -> RdmaResult<()> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    pub fn max_inject_write(&self) -> usize {
        0
    }

    pub fn create_endpoint(
        &self,
        _tx_depth: usize,
        _rx_depth: usize,
    ) -> RdmaResult<LibfabricEndpoint> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }
}

pub struct LibfabricEndpoint {
    _private: PhantomData<()>,
}

impl RdmaEndpoint for LibfabricEndpoint {
    fn local_addr(&self) -> RdmaResult<curvine_rdma::EndpointAddr> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    fn remote_addr(&self) -> Option<curvine_rdma::EndpointAddr> {
        None
    }

    fn connect<'a>(
        &'a mut self,
        _remote: &curvine_rdma::EndpointAddr,
        _timeout_ms: u64,
    ) -> curvine_rdma::BoxFuture<'a, RdmaResult<()>> {
        Box::pin(async {
            Err(RdmaError::Unsupported(
                "curvine-libfabric built without the 'libfabric' feature".into(),
            ))
        })
    }

    fn accept<'a>(
        &'a mut self,
        _timeout_ms: u64,
    ) -> curvine_rdma::BoxFuture<'a, RdmaResult<curvine_rdma::EndpointAddr>> {
        Box::pin(async {
            Err(RdmaError::Unsupported(
                "curvine-libfabric built without the 'libfabric' feature".into(),
            ))
        })
    }

    fn poll_completions(&mut self, _out: &mut Vec<curvine_rdma::Completion>) -> RdmaResult<usize> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    fn post_send(&mut self, _local: RegisteredSlice<'_>, _ctx: u64) -> RdmaResult<()> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    fn post_recv(&mut self, _local: RegisteredSlice<'_>, _ctx: u64) -> RdmaResult<()> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    fn post_write(
        &mut self,
        _local: RegisteredSlice<'_>,
        _remote: RemoteRegion,
        _ctx: u64,
    ) -> RdmaResult<()> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    fn post_read(
        &mut self,
        _local: RegisteredSlice<'_>,
        _remote: RemoteRegion,
        _ctx: u64,
    ) -> RdmaResult<()> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    fn post_inject_write(&mut self, _payload: &[u8], _remote: RemoteRegion) -> RdmaResult<()> {
        Err(RdmaError::Unsupported(
            "curvine-libfabric built without the 'libfabric' feature".into(),
        ))
    }

    fn tx_size_left(&self) -> usize {
        0
    }

    fn rx_size_left(&self) -> usize {
        0
    }

    fn shutdown(&mut self) -> RdmaResult<()> {
        Ok(())
    }
}
