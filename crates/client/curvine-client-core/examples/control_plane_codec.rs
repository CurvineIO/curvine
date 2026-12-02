// Copyright 2026 OPPO.
// SPDX-License-Identifier: Apache-2.0

//! Isolate request protobuf encoding and record framing from the network benchmark.
use bytes::{BufMut, BytesMut};
use curvine_fs_api::RpcCode;
use curvine_proto::*;
use curvine_rpc::message::MessageBuilder;
use prost::Message;
use serde_json::json;
use std::hint::black_box;
use std::time::Instant;

fn record<T: Message>(op: &str, code: RpcCode, request: T, count: u32) {
    let protocol = MessageBuilder::new_rpc(code).build().protocol;
    for mode in ["orpc", "grpc"] {
        let mut output = BytesMut::with_capacity(1024);
        let start = Instant::now();
        for _ in 0..count {
            let request = black_box(&request);
            output.clear();
            if mode == "orpc" {
                MessageBuilder::protocol(protocol)
                    .proto_header_ref(request)
                    .build()
                    .encode(&mut output)
                    .unwrap();
            } else {
                // Tonic's uncompressed message record: one compression byte and a
                // big-endian u32 length. HTTP/2 and metadata are measured on the link.
                output.put_u8(0);
                output.put_u32(request.encoded_len() as u32);
                request.encode(&mut output).unwrap();
            }
            black_box(&output[..]);
        }
        let nanos = start.elapsed().as_secs_f64() * 1e9 / f64::from(count);
        println!(
            "{}",
            json!({"op":op, "transport":mode, "iterations":count,"request_proto_bytes":request.encoded_len(),
            "request_record_bytes":output.len(), "encode_frame_ns":nanos})
        );
    }
}

fn main() {
    let count = 1_000_000;
    let client = ClientAddressProto {
        client_name: "00000000-0000-4000-8000-000000000001".into(),
        hostname: "192.0.2.2".into(),
        ip_addr: "192.0.2.2".into(),
        ..Default::default()
    };
    record(
        "status",
        RpcCode::FileStatus,
        GetFileStatusRequest {
            path: "/".into(),
            ..Default::default()
        },
        count,
    );
    record(
        "allocate",
        RpcCode::AddBlock,
        AddBlockRequest {
            path: "/bench-001".into(),
            client_address: client.clone(),
            located: true,
            ..Default::default()
        },
        count,
    );
    record(
        "lease",
        RpcCode::ClientHeartbeat,
        ClientHeartbeatRequest {
            client,
            heartbeat_interval_ms: 1000,
            ..Default::default()
        },
        count,
    );
    record(
        "heartbeat",
        RpcCode::WorkerHeartbeat,
        WorkerHeartbeatRequest {
            cluster_id: "curvine".into(),
            worker_id: 1,
            status: 1,
            address: WorkerAddressProto {
                worker_id: 1,
                hostname: "192.0.2.1".into(),
                ip_addr: "192.0.2.1".into(),
                rpc_port: 8997,
                web_port: 9001,
                ..Default::default()
            },
            worker_session_id: Some("benchmark-heartbeat".into()),
            ..Default::default()
        },
        count,
    );
    record(
        "create",
        RpcCode::CreateFile,
        CreateFileRequest {
            path: "/bench-001".into(),
            flags: 1,
            ..Default::default()
        },
        count,
    );
}
