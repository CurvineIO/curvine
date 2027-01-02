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

use curvine_config::ClusterConf;
use curvine_proto::{master_service_client::MasterServiceClient, GetFilesystemInfoRequest};
use curvine_rpc::grpc::{set_request_id, TransportConfig};
use curvine_runtime::common::Utils;
use std::time::Duration;

/// Probe this process directly. Following a redirect would identify a follower as the leader.
pub async fn leader_ready(conf: &ClusterConf) -> bool {
    let addr = conf.master_addr();
    let grpc = &conf.client.grpc;
    let tls = grpc.client_tls(&addr.hostname).expect("test client TLS");
    let endpoint = TransportConfig::default()
        .endpoint(grpc.uri(&addr.hostname, addr.port), tls.as_ref())
        .expect("test master endpoint");
    let mut client = MasterServiceClient::new(endpoint.connect_lazy());
    let mut request = tonic::Request::new(GetFilesystemInfoRequest::default());
    set_request_id(&mut request, Utils::req_id());
    matches!(
        tokio::time::timeout(Duration::from_secs(2), client.get_filesystem_info(request)).await,
        Ok(Ok(_))
    )
}

pub async fn leader_index(confs: &[ClusterConf]) -> Option<usize> {
    for (index, conf) in confs.iter().enumerate() {
        if leader_ready(conf).await {
            return Some(index);
        }
    }
    None
}
