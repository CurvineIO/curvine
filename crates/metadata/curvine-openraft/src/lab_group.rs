// Copyright 2026 OPPO.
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

use crate::LabNode;
use curvine_runtime::common::FastHashMap;

pub struct LabGroup {
    nodes: FastHashMap<u64, LabNode>,
}

impl LabGroup {
    pub fn new(nodes: FastHashMap<u64, LabNode>) -> Self {
        LabGroup { nodes }
    }

    pub fn nodes(&self) -> &FastHashMap<u64, LabNode> {
        &self.nodes
    }
}
