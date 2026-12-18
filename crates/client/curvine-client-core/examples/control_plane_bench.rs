// Copyright 2026 OPPO.
// SPDX-License-Identifier: Apache-2.0

//! Run the same native-client workload against an isolated cluster on each revision.
use curvine_client_core::block::BlockWriterRemote;
use curvine_client_core::file::{CurvineFileSystem, FsClient, FsContext};
use curvine_config::ClusterConf;
use curvine_error::FsResult;
use curvine_fs_api::{Path, Reader, RpcCode, Writer};
use curvine_proto::{
    ClientHeartbeatRequest, ClientHeartbeatResponse, WorkerAddressProto, WorkerHeartbeatRequest,
    WorkerHeartbeatResponse,
};
use curvine_runtime::runtime::RpcRuntime;
use futures::{stream, StreamExt};
use serde_json::json;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Instant;

fn worker_heartbeat(client: &FsClient, status: i32) -> WorkerHeartbeatRequest {
    // A separate zero-capacity worker in the disposable benchmark cluster.
    let id = u32::MAX - 1;
    WorkerHeartbeatRequest {
        cluster_id: client.conf().cluster_id.clone(),
        worker_id: id,
        status,
        worker_session_id: Some("benchmark-heartbeat".to_owned()),
        address: WorkerAddressProto {
            worker_id: id,
            hostname: "192.0.2.2".into(),
            ip_addr: "192.0.2.2".into(),
            rpc_port: 9001,
            ..Default::default()
        },
        ..Default::default()
    }
}

async fn create_bench_file(client: &FsClient, path: &Path) -> FsResult<curvine_model::FileStatus> {
    let options = curvine_model::CreateFileOptsBuilder::new()
        .block_size(1024 * 1024)
        .build();
    client.create_with_opts(path, options, false).await
}

async fn operation(client: &FsClient, name: &str, path: &Path) -> FsResult<u64> {
    let start = Instant::now();
    match name {
        "status" => {
            client.file_status(path).await?;
        }
        "lease" => {
            let response: ClientHeartbeatResponse = client
                .rpc(
                    RpcCode::ClientHeartbeat,
                    ClientHeartbeatRequest {
                        client: client.context().client_addr_pb(),
                        heartbeat_interval_ms: 1000,
                        ..Default::default()
                    },
                )
                .await?;
            assert!(response.session_timeout_ms > 0);
        }
        "heartbeat" => {
            let _: WorkerHeartbeatResponse = client
                .rpc(RpcCode::WorkerHeartbeat, worker_heartbeat(client, 1))
                .await?;
        }
        "allocate" => {
            let block = client.add_block(path, vec![], 0, None).await?;
            assert!(!block.locs.is_empty());
        }
        "write-setup" => {
            let status = create_bench_file(client, path).await?;
            let block = client.add_block(path, vec![], 0, None).await?;
            let mut writer = BlockWriterRemote::new(
                client.context(),
                block.block.clone(),
                block.locs[0].clone(),
                0,
                status.block_size,
            )
            .await?;
            let elapsed = start.elapsed().as_nanos() as u64;
            writer.cancel().await?;
            return Ok(elapsed);
        }
        _ => unreachable!(),
    }
    Ok(start.elapsed().as_nanos() as u64)
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<_> = std::env::args().collect();
    if let [_, config, action, name, content] = args.as_slice() {
        let conf = ClusterConf::from(config)?;
        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        if action == "worker-query" {
            let endpoint = curvine_net::net::InetAddr::new(name, content.parse::<u16>()?);
            return rt.block_on(async {
                let connection = curvine_rpc::client::RpcClient::with_buffer(
                    rt.clone(),
                    &endpoint,
                    &conf.client_rpc_conf(),
                )
                .await?;
                let response: curvine_proto::QueryTransferTaskResponse =
                    curvine_rpc::RpcUtils::proto_rpc::<_, _, curvine_error::FsError>(
                        &connection,
                        std::time::Duration::from_secs(3),
                        RpcCode::QueryTransferTask,
                        curvine_proto::QueryTransferTaskRequest {
                            job_id: "absent-probe".into(),
                            ..Default::default()
                        },
                    )
                    .await?;
                if response.found {
                    return Err("unexpected task".into());
                }
                Ok(())
            });
        }
        let fs = CurvineFileSystem::with_rt(conf, rt.clone())?;
        let path = Path::from_str(name)?;
        rt.block_on(async {
            match action.as_str() {
                "put" => {
                    let mut writer = fs.create(&path, false).await?;
                    writer.write(content.as_bytes()).await?;
                    writer.complete().await?;
                }
                "get" => {
                    let mut reader = fs.open(&path).await?;
                    let actual = reader.read_as_string().await?;
                    reader.complete().await?;
                    if actual != *content {
                        return Err("cross-version read returned different bytes".into());
                    }
                }
                _ => return Err("expected put or get".into()),
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        return Ok(());
    }
    let [_, config, op, count, concurrency, prefix] = args.as_slice() else {
        return Err("usage: control_plane_bench CONFIG status|allocate|lease|heartbeat|write-setup COUNT CONCURRENCY NEW_PATH_PREFIX".into());
    };
    let count: usize = count.parse()?;
    let concurrency: usize = concurrency.parse()?;
    if count == 0
        || concurrency == 0
        || !matches!(
            op.as_str(),
            "status" | "lease" | "heartbeat" | "allocate" | "write-setup"
        )
    {
        return Err("invalid workload or sample count".into());
    }
    let ctx = Arc::new(FsContext::new(ClusterConf::from(config)?)?);
    let client = FsClient::new(ctx.clone());
    ctx.clone_runtime().block_on(async {
        let root = Path::from_str("/")?;
        client.file_status(&root).await?;
        if op == "heartbeat" {
            let _: WorkerHeartbeatResponse = client.rpc(RpcCode::WorkerHeartbeat, worker_heartbeat(&client, 0)).await?;
        }
        let mut paths = Vec::with_capacity(count);
        for i in 0..count {
            let path = match op.as_str() {
                "allocate" | "write-setup" => Path::from_str(format!("{prefix}-{i}"))?,
                _ => root.clone(),
            };
            if op == "allocate" {
                create_bench_file(&client, &path).await?;
            }
            paths.push(path);
        }
        println!("READY");
        io::stdout().flush()?;
        let mut input = String::new();
        if io::stdin().read_line(&mut input)? == 0 {
            return Err("missing start signal".into());
        }
        let start = Instant::now();
        let responses: Vec<_> = stream::iter(paths.iter())
            .map(|path| operation(&client, op, path))
            .buffer_unordered(concurrency)
            .collect()
            .await;
        let elapsed = start.elapsed().as_secs_f64();
        let mut ns = Vec::with_capacity(count);
        let mut first_error = None;
        for response in responses {
            match response {
                Ok(duration) => ns.push(duration),
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
        }
        if let Some(error) = first_error { eprintln!("operation failed: {error}"); }
        ns.sort_unstable();
        let percentile = |p: usize| (!ns.is_empty()).then(|| ns[(ns.len() * p).div_ceil(100) - 1] as f64 / 1000.0);
        println!(
            "{}",
            json!({"count":count,"concurrency":concurrency,"seconds":elapsed,
            "failed":count - ns.len(),"ops_s":ns.len() as f64 / elapsed,"p50_us":percentile(50),"p99_us":percentile(99)})
        );
        io::stdout().flush()?;
        input.clear();
        io::stdin().read_line(&mut input)?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
}
