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

mod connect_guard;
mod cq_entry;
mod ep_state;
mod mock_domain;
mod mock_endpoint;
mod mock_ep;
mod mock_shared;
mod pending_recv;
mod region_backing;

#[cfg(test)]
mod mock_test;

pub use mock_domain::MockDomain;
