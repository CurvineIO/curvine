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

use std::fmt;

use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabNode {
    pub hostname: String,
    pub port: u16,
}

impl LabNode {
    pub fn new(hostname: impl Into<String>, port: u16) -> Self {
        Self {
            hostname: hostname.into(),
            port,
        }
    }
}

impl fmt::Display for LabNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&format!("{}:{}", self.hostname, self.port))
    }
}

/// Opaque replicated payload.
///
/// The journal envelope does not interpret the bytes: the state machine
/// decodes them, the same way `curvine-raft` only sees a `data` byte slice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabCommand(Vec<u8>);

impl LabCommand {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Display for LabCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

/// Outcome of applying one replicated payload.
///
/// Mirrors the only thing the journal path reports back: success, or an error
/// the business layer wants the client to see.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum LabResponse {
    #[default]
    Applied,
    Rejected(String),
}

openraft_core::declare_raft_types!(
    pub LabTypeConfig:
        D = LabCommand,
        R = LabResponse,
        Node = LabNode,
);

#[cfg(test)]
mod tests {
    use super::*;
    use openraft_core::RaftTypeConfig;

    fn assert_lab_config<C>()
    where
        C: RaftTypeConfig<D = LabCommand, R = LabResponse, Node = LabNode>,
    {
    }

    #[test]
    fn type_config_uses_lab_types() {
        assert_lab_config::<LabTypeConfig>();
    }

    #[test]
    fn command_round_trip_preserves_bytes() {
        let command = LabCommand::new(vec![1, 2, 3]);

        let encoded = bincode::serialize(&command).unwrap();
        let decoded: LabCommand = bincode::deserialize(&encoded).unwrap();

        assert_eq!(decoded, command);
        assert_eq!(decoded.as_bytes(), &[1, 2, 3]);
    }

    #[test]
    fn response_round_trip() {
        let responses = [
            LabResponse::Applied,
            LabResponse::Rejected("bad payload".to_string()),
        ];

        for response in responses {
            let encoded = bincode::serialize(&response).unwrap();
            let decoded: LabResponse = bincode::deserialize(&encoded).unwrap();

            assert_eq!(decoded, response);
        }
    }

    #[test]
    fn node_display_is_address() {
        let node = LabNode::new("127.0.0.1", 9000);

        assert_eq!(node.to_string(), "127.0.0.1:9000");
    }
}
