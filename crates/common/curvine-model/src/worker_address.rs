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

use curvine_net::net::InetAddr;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkerAddress {
    pub worker_id: u32,
    pub hostname: String,
    pub ip_addr: String,
    /// ORPC block-data endpoint.
    pub rpc_port: u32,
    pub web_port: u32,
    /// gRPC worker-control endpoint. Old peers omit this field.
    #[serde(default, with = "curvine_runtime::common::text_only_option")]
    pub control_rpc_port: Option<u32>,
}

impl WorkerAddress {
    pub fn is_local(&self, hostname: &str) -> bool {
        self.hostname == hostname
    }

    pub fn same_endpoint(&self, other: &Self) -> bool {
        self.hostname == other.hostname
            && self.ip_addr == other.ip_addr
            && self.rpc_port == other.rpc_port
    }

    pub fn connect_addr(&self) -> String {
        format!("{}:{}", self.ip_addr, self.rpc_port)
    }

    pub fn inet_addr(&self) -> InetAddr {
        InetAddr::new(self.ip_addr.clone(), self.rpc_port as u16)
    }

    pub fn control_addr(&self) -> InetAddr {
        InetAddr::new(
            self.ip_addr.clone(),
            self.control_rpc_port.unwrap_or(self.rpc_port) as u16,
        )
    }
}

impl PartialEq for WorkerAddress {
    fn eq(&self, other: &Self) -> bool {
        self.worker_id == other.worker_id
    }
}

impl Eq for WorkerAddress {}

impl Hash for WorkerAddress {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.worker_id.hash(state);
    }
}

impl Display for WorkerAddress {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "worker_id = {}, addr = {}/{}:{}",
            self.worker_id, self.hostname, self.ip_addr, self.rpc_port
        )
    }
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use curvine_runtime::common::SerdeUtils;

    #[test]
    fn worker_address_in_a_legacy_task_preserves_following_fields() {
        let worker = WorkerAddress {
            worker_id: 7,
            hostname: "worker.example".into(),
            ip_addr: "192.0.2.1".into(),
            rpc_port: 8997,
            web_port: 9001,
            control_rpc_port: Some(9005),
        };
        let old = (
            worker.worker_id,
            &worker.hostname,
            &worker.ip_addr,
            worker.rpc_port,
            worker.web_port,
        );
        let bytes = SerdeUtils::serialize(&(&worker, 1234_u64)).unwrap();
        assert_eq!(bytes, SerdeUtils::serialize(&(old, 1234_u64)).unwrap());
        let (decoded, following): (WorkerAddress, u64) = SerdeUtils::deserialize(&bytes).unwrap();
        assert_eq!(decoded.control_rpc_port, None);
        assert_eq!(following, 1234);
        let json = serde_json::to_value(&worker).unwrap();
        assert_eq!(json["control_rpc_port"], 9005);
    }
}
