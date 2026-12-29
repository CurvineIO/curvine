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

use curvine_rdma::*;

#[test]
fn exports_the_rdma_abstraction_surface() {
    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}

    assert_send::<AlignedBuffer>();
    assert_send_sync::<MemoryRegion>();
    assert_send_sync::<EndpointAddr>();
    assert_send_sync::<MockDomain>();

    let _: Option<&dyn RdmaEndpoint> = None;
    let _: RdmaResult<()> = Ok(());
    let _ = Access::data_plane();
}
