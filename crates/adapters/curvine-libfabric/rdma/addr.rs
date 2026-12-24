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

use curvine_rdma::{EndpointAddr, RdmaError, RdmaResult};

pub(crate) fn encode(raw: &[u8]) -> EndpointAddr {
    let mut bytes = Vec::with_capacity(raw.len() + 1);
    bytes.push(1);
    bytes.extend_from_slice(raw);
    EndpointAddr::from_bytes(bytes)
}

pub(crate) fn decode(addr: &EndpointAddr) -> RdmaResult<Vec<u8>> {
    let bytes = addr.as_bytes();
    match bytes.split_first() {
        Some((1, rest)) if !rest.is_empty() && rest.len() <= 128 => Ok(rest.to_vec()),
        Some((1, _)) => Err(RdmaError::InvalidConfig(
            "libfabric endpoint address has invalid length".into(),
        )),
        _ => Err(RdmaError::InvalidConfig(
            "endpoint address is not a libfabric address".into(),
        )),
    }
}
