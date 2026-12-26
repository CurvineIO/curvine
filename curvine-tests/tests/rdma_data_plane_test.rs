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

//! End-to-end Curvine RDMA data-plane tests over `MiniCluster` / `CurvineFileSystem`.

use bytes::BytesMut;
use curvine_core_error::CommonResult;
use curvine_error::FsError;
use curvine_fs_api::{Path, Reader, Writer};
use curvine_runtime::runtime::RpcRuntime;
use curvine_tests::Testing;
use std::sync::Arc;

fn deterministic_payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(31) ^ (seed as usize)) % 251) as u8)
        .collect()
}

#[test]
fn rdma_e2e_write_read_seek_and_small_io_bypass() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| {
            conf.worker.rdma.enabled = true;
            conf.worker.rdma.backend = "tcp-rma".to_string();
            conf.worker.rdma.chunk_size = "256KB".to_string();
            conf.worker.rdma.mr_pool = "4MB".to_string();
            conf.worker.rdma.hugepage = false;
            conf.worker.rdma.fallback = "fail".to_string();
        })
        .build()?;
    let _cluster = testing.start_cluster()?;

    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.replicas = 1;
    conf.client.block_size = 2 * 1024 * 1024;
    conf.client.write_chunk_size = 128 * 1024;
    conf.client.read_chunk_size = 128 * 1024;
    conf.client.write_pipeline_depth = 4;
    conf.client.read_pipeline_depth = 4;
    conf.client.rdma.enabled = true;
    conf.client.rdma.backend = "tcp-rma".to_string();
    conf.client.rdma.chunk_size = "256KB".to_string();
    conf.client.rdma.mr_pool = "4MB".to_string();
    conf.client.rdma.hugepage = false;
    conf.client.rdma.fallback = "fail".to_string();
    conf.client.rdma.small_io_write = "256KB".to_string();
    conf.client.rdma.small_io_read = "32KB".to_string();

    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    rt.block_on(async move {
        // 1. Multi-chunk RDMA write + seek overwrite + flush + complete + pipelined RDMA read + seek.
        let path = Path::from_str("/rdma_roundtrip.bin")?;
        let mut payload = deterministic_payload(1_500_000, 17);
        let mut writer = fs.create(&path, true).await?;
        for chunk in payload.chunks(128 * 1024) {
            writer.write(chunk).await?;
        }
        // Seek into an earlier chunk and overwrite via RDMA.
        let patch = deterministic_payload(64 * 1024, 99);
        let patch_off = 256 * 1024usize;
        payload[patch_off..patch_off + patch.len()].copy_from_slice(&patch);
        writer.seek(patch_off as i64).await?;
        writer.write(&patch).await?;
        writer.flush().await?;
        writer.complete().await?;

        let mut reader = fs.open(&path).await?;
        let mut got = Vec::with_capacity(payload.len());
        let mut buf = BytesMut::zeroed(128 * 1024);
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(got, payload);

        // Seek back via RDMA reader and verify middle slice.
        reader.seek(patch_off as i64).await?;
        let mut patch_buf = vec![0u8; patch.len()];
        let n = reader.read_full(&mut patch_buf).await?;
        assert_eq!(n, patch.len());
        assert_eq!(patch_buf, patch);
        reader.complete().await?;

        // 2. Small-IO TCP bypass (< small_io_read=32KB) cleanly works even with fallback="fail".
        let small_path = Path::from_str("/rdma_small_io.bin")?;
        let small_data = deterministic_payload(8192, 5);
        let mut sw = fs.create(&small_path, true).await?;
        sw.write(&small_data).await?;
        sw.complete().await?;

        let mut sr = fs.open(&small_path).await?;
        let mut small_got = vec![0u8; small_data.len()];
        let sn = sr.read_full(&mut small_got).await?;
        assert_eq!(sn, small_data.len());
        assert_eq!(small_got, small_data);
        sr.complete().await?;

        Ok::<(), FsError>(())
    })?;

    Ok(())
}

#[test]
fn rdma_e2e_bootstrap_rejection_fallback_tcp_vs_fail() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| {
            // Worker explicitly disables RDMA.
            conf.worker.rdma.enabled = false;
        })
        .build()?;
    let _cluster = testing.start_cluster()?;

    let mut base_conf = testing.get_active_cluster_conf()?;
    base_conf.client.short_circuit = false;
    base_conf.client.replicas = 1;
    base_conf.client.block_size = 1024 * 1024;
    base_conf.client.write_chunk_size = 64 * 1024;
    base_conf.client.read_chunk_size = 64 * 1024;
    base_conf.client.rdma.enabled = true;
    base_conf.client.rdma.backend = "tcp-rma".to_string();
    base_conf.client.rdma.chunk_size = "256KB".to_string();
    base_conf.client.rdma.mr_pool = "4MB".to_string();
    base_conf.client.rdma.hugepage = false;
    base_conf.client.rdma.small_io_write = "64KB".to_string();
    base_conf.client.rdma.small_io_read = "32KB".to_string();

    // fallback = "tcp": bootstrap decline falls back seamlessly to TCP for both write & read.
    let mut tcp_conf = base_conf.clone();
    tcp_conf.client.rdma.fallback = "tcp".to_string();
    let rt_tcp = Arc::new(tcp_conf.client_rpc_conf().create_runtime());
    let fs_tcp = testing.get_fs(Some(rt_tcp.clone()), Some(tcp_conf))?;
    let payload = deterministic_payload(256 * 1024, 41);
    let path = Path::from_str("/rdma_fallback_tcp.bin")?;

    let payload_clone = payload.clone();
    let path_clone = path.clone();
    rt_tcp.block_on(async move {
        let mut w = fs_tcp.create(&path_clone, true).await?;
        w.write(&payload_clone).await?;
        w.complete().await?;

        let mut r = fs_tcp.open(&path_clone).await?;
        let mut got = vec![0u8; payload_clone.len()];
        let n = r.read_full(&mut got).await?;
        assert_eq!(n, payload_clone.len());
        assert_eq!(got, payload_clone);
        r.complete().await?;
        Ok::<(), FsError>(())
    })?;

    // fallback = "fail": bootstrap decline fails loudly on open/write.
    let mut fail_conf = base_conf;
    fail_conf.client.rdma.fallback = "fail".to_string();
    let rt_fail = Arc::new(fail_conf.client_rpc_conf().create_runtime());
    let fs_fail = testing.get_fs(Some(rt_fail.clone()), Some(fail_conf))?;
    let fail_res: Result<(), FsError> = rt_fail.block_on(async move {
        let fail_path = Path::from_str("/rdma_fallback_fail.bin")?;
        let mut w = fs_fail.create(&fail_path, true).await?;
        w.write(&payload).await?;
        w.complete().await?;
        Ok(())
    });
    assert!(fail_res.is_err());

    Ok(())
}

#[test]
fn rdma_e2e_multi_replica_pipeline_write_and_read() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(3)
        .mutate_conf(|conf| {
            conf.worker.rdma.enabled = true;
            conf.worker.rdma.backend = "tcp-rma".to_string();
            conf.worker.rdma.chunk_size = "256KB".to_string();
            conf.worker.rdma.mr_pool = "4MB".to_string();
            conf.worker.rdma.hugepage = false;
            conf.worker.rdma.fallback = "fail".to_string();
        })
        .build()?;
    let _cluster = testing.start_cluster()?;

    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.replicas = 3;
    conf.client.block_size = 1024 * 1024;
    conf.client.write_chunk_size = 128 * 1024;
    conf.client.read_chunk_size = 128 * 1024;
    conf.client.write_pipeline_depth = 3;
    conf.client.read_pipeline_depth = 3;
    conf.client.rdma.enabled = true;
    conf.client.rdma.backend = "tcp-rma".to_string();
    conf.client.rdma.chunk_size = "256KB".to_string();
    conf.client.rdma.mr_pool = "4MB".to_string();
    conf.client.rdma.hugepage = false;
    conf.client.rdma.fallback = "fail".to_string();
    conf.client.rdma.small_io_write = "64KB".to_string();
    conf.client.rdma.small_io_read = "32KB".to_string();

    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    rt.block_on(async move {
        let path = Path::from_str("/rdma_3replica.bin")?;
        let payload = deterministic_payload(768 * 1024, 73);
        let mut w = fs.create(&path, true).await?;
        for chunk in payload.chunks(128 * 1024) {
            w.write(chunk).await?;
        }
        w.complete().await?;

        let mut r = fs.open(&path).await?;
        let mut got = Vec::with_capacity(payload.len());
        let mut buf = BytesMut::zeroed(128 * 1024);
        loop {
            let n = r.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
        }
        r.complete().await?;
        assert_eq!(got, payload);
        Ok::<(), FsError>(())
    })?;

    Ok(())
}

#[test]
fn rdma_e2e_optional_hardware_verbs_roundtrip() -> CommonResult<()> {
    if std::env::var("CURVINE_RDMA_TEST").ok().as_deref() != Some("1") {
        return Ok(());
    }

    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| {
            conf.worker.rdma.enabled = true;
            conf.worker.rdma.backend = "verbs".to_string();
            conf.worker.rdma.chunk_size = "256KB".to_string();
            conf.worker.rdma.mr_pool = "4MB".to_string();
            conf.worker.rdma.hugepage = false;
            conf.worker.rdma.allow_foreign_subnet = true;
            conf.worker.rdma.fallback = "fail".to_string();
        })
        .build()?;
    let _cluster = testing.start_cluster()?;

    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.replicas = 1;
    conf.client.block_size = 2 * 1024 * 1024;
    conf.client.write_chunk_size = 128 * 1024;
    conf.client.read_chunk_size = 128 * 1024;
    conf.client.write_pipeline_depth = 4;
    conf.client.read_pipeline_depth = 4;
    conf.client.rdma.enabled = true;
    conf.client.rdma.backend = "verbs".to_string();
    conf.client.rdma.chunk_size = "256KB".to_string();
    conf.client.rdma.mr_pool = "4MB".to_string();
    conf.client.rdma.hugepage = false;
    conf.client.rdma.fallback = "fail".to_string();
    conf.client.rdma.small_io_write = "64KB".to_string();
    conf.client.rdma.small_io_read = "32KB".to_string();

    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    rt.block_on(async move {
        let path = Path::from_str("/rdma_verbs_hw.bin")?;
        let payload = deterministic_payload(1_048_576, 88);
        let mut w = fs.create(&path, true).await?;
        for chunk in payload.chunks(128 * 1024) {
            w.write(chunk).await?;
        }
        w.complete().await?;

        let mut r = fs.open(&path).await?;
        let mut got = Vec::with_capacity(payload.len());
        let mut buf = BytesMut::zeroed(128 * 1024);
        loop {
            let n = r.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
        }
        r.complete().await?;
        assert_eq!(got, payload);
        Ok::<(), FsError>(())
    })?;

    Ok(())
}
