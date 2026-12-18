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

use curvine_client_core::block::BlockClientPool;
use curvine_client_core::file::FsContext;
use curvine_config::ClusterConf;
use curvine_model::WorkerAddress;
use curvine_runtime::runtime::RpcRuntime;
use std::net::TcpListener;
use std::sync::Arc;

// Keep exact process-wide counts isolated from other connection pool tests.
#[test]
fn count_each_connection_event_once() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut addr = WorkerAddress {
        worker_id: 1,
        hostname: "127.0.0.1".into(),
        ip_addr: "127.0.0.1".into(),
        rpc_port: listener.local_addr().unwrap().port().into(),
        web_port: 0,
        control_rpc_port: None,
    };
    let ctx = FsContext::new(ClusterConf::default()).unwrap();
    ctx.clone_runtime().block_on(async {
        let pool = Arc::new(BlockClientPool::new(true, 1, 30_000));
        pool.release(pool.acquire_read(&ctx, &addr).await.unwrap());
        assert_action("discard", 0);
        drop(pool.acquire_read(&ctx, &addr).await.unwrap()); // abandoned after reuse

        let first = pool.acquire_read(&ctx, &addr).await.unwrap();
        let second = pool.acquire_read(&ctx, &addr).await.unwrap();
        pool.release(first);
        pool.release(second); // full
        let mut reused = pool.acquire_read(&ctx, &addr).await.unwrap();
        reused.clear_pool();
        reused.clear_pool();
        assert_action("discard", 2);
        drop(reused);
        assert_action("discard", 3);

        let expired = Arc::new(BlockClientPool::new(true, 1, 0));
        expired.release(expired.acquire_read(&ctx, &addr).await.unwrap());
        expired.clear_idle_conn();
        assert_eq!(expired.idle_conn(), 0);

        let direct = Arc::new(BlockClientPool::new(false, 1, 0));
        direct.release(direct.acquire_read(&ctx, &addr).await.unwrap());
        addr.rpc_port = 0;
        assert!(direct.acquire_read(&ctx, &addr).await.is_err());
    });

    for (action, count) in [
        ("new", 5),
        ("reuse", 2),
        ("return", 3),
        ("discard", 5),
        ("connect_error", 1),
    ] {
        assert_action(action, count);
    }
}

fn assert_action(action: &str, count: usize) {
    let output = FsContext::get_metrics().text_output().unwrap();
    let sample = format!(r#"client_block_connection_total{{action="{action}"}} {count}"#);
    assert!(
        output.lines().any(|line| line.ends_with(&sample)),
        "{sample}"
    );
}
