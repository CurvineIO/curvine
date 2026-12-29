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

use crate::Completion;
use crate::EndpointAddr;
use crate::RdmaResult;
use crate::RegisteredSlice;
use crate::RemoteRegion;
use std::future::Future;
use std::pin::Pin;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A single-owner RDMA endpoint; registered buffers must stay valid until their completions are polled.
pub trait RdmaEndpoint: Send {
    fn local_addr(&self) -> RdmaResult<EndpointAddr>;

    fn remote_addr(&self) -> Option<EndpointAddr>;

    fn connect(&mut self, remote: &EndpointAddr, timeout_ms: u64) -> BoxFuture<'_, RdmaResult<()>>;

    fn accept(&mut self, timeout_ms: u64) -> BoxFuture<'_, RdmaResult<EndpointAddr>>;

    fn poll_completions(&mut self, out: &mut Vec<Completion>) -> RdmaResult<usize>;

    fn post_send(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()>;

    fn post_recv(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()>;

    fn post_write(
        &mut self,
        local: RegisteredSlice<'_>,
        remote: RemoteRegion,
        ctx: u64,
    ) -> RdmaResult<()>;

    fn post_read(
        &mut self,
        local: RegisteredSlice<'_>,
        remote: RemoteRegion,
        ctx: u64,
    ) -> RdmaResult<()>;

    fn post_inject_write(&mut self, buf: &[u8], remote: RemoteRegion) -> RdmaResult<()>;

    fn tx_size_left(&self) -> usize;

    fn rx_size_left(&self) -> usize;

    fn shutdown(&mut self) -> RdmaResult<()>;
}
