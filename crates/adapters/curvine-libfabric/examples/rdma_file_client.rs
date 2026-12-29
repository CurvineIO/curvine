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

//! Client for the RDMA file server: RMA WRITE for PUT and RMA READ for GET.
//!
//! Pattern generation, CRC32C and verification run on the blocking pool while
//! the control/RMA loops stay responsive.
//!
//! See `rdma_file_server.rs` for the control protocol.

#[path = "common/mod.rs"]
mod common;

use common::{
    chunk_len, hex_decode, parse_u64, sanitize_message, total_chunks, BufferPtr, ControlReader,
    Pattern, SlotPtr, TransferReport, RDMA_CHUNK_SIZE, RDMA_RING_SLOTS,
};
use crc32c::crc32c;
use curvine_libfabric::{LibfabricDomain, LibfabricEndpoint};
use curvine_rdma::{
    Access, AlignedBuffer, EndpointAddr, MemoryRegion, RdmaEndpoint, RegisteredSlice, RemoteRegion,
};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

const TX_DEPTH: usize = 64;
const RX_DEPTH: usize = 16;
const HANDSHAKE_TIMEOUT_MS: u64 = 30_000;
const POLL_INTERVAL: Duration = Duration::from_micros(100);

type CResult<T> = Result<T, String>;

fn err_str(error: impl std::fmt::Display) -> String {
    sanitize_message(&error.to_string())
}

fn parse_arg(args: &[String], flag: &str) -> Result<String, String> {
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|index| args.get(index + 1).cloned())
        .ok_or_else(|| format!("missing required argument {flag}"))
}

struct Handshake {
    file_len: u64,
    ep_addr: Vec<u8>,
    region_addr: u64,
    region_key: u64,
}

fn parse_handshake(line: &str) -> CResult<Handshake> {
    let tokens: Vec<&str> = line.split_whitespace().collect();
    match tokens.as_slice() {
        ["OK", file_len, ep_hex, region_addr, region_key, region_len, slots, chunk] => {
            let file_len = parse_u64(file_len, "file_len")?;
            let ep_addr = hex_decode(ep_hex)?;
            if ep_addr.is_empty() {
                return Err("server returned an empty endpoint address".to_string());
            }
            let region_addr = parse_u64(region_addr, "region_addr")?;
            let region_key = parse_u64(region_key, "region_key")?;
            let region_len = parse_u64(region_len, "region_len")?;
            let slots = slots.parse::<usize>().map_err(err_str)?;
            let chunk = chunk.parse::<usize>().map_err(err_str)?;
            if slots != RDMA_RING_SLOTS || chunk != RDMA_CHUNK_SIZE {
                return Err(format!(
                    "unsupported server geometry: slots={slots}, chunk={chunk}"
                ));
            }
            if region_len != (slots * chunk) as u64 {
                return Err(format!(
                    "server region length {region_len} does not match {slots}x{chunk}"
                ));
            }
            Ok(Handshake {
                file_len,
                ep_addr,
                region_addr,
                region_key,
            })
        }
        _ => Err(format!("unexpected handshake: {line}")),
    }
}

async fn read_response<R: AsyncRead + Unpin>(reader: &mut ControlReader<R>) -> CResult<String> {
    let trimmed = reader.read_line().await?;
    if let Some(message) = trimmed.strip_prefix("ERR ") {
        return Err(format!("server error: {message}"));
    }
    Ok(trimmed)
}

async fn prepare_put_chunk(pattern: Arc<Pattern>, mut data: SlotPtr, seq: u64) -> CResult<u32> {
    tokio::task::spawn_blocking(move || {
        pattern.fill(data.as_mut_slice(), seq * RDMA_CHUNK_SIZE as u64);
        crc32c(data.as_slice())
    })
    .await
    .map_err(err_str)
}

#[allow(clippy::too_many_arguments)]
async fn client_put<R, W>(
    reader: &mut ControlReader<R>,
    writer: &mut W,
    ep: &mut LibfabricEndpoint,
    region: &MemoryRegion,
    slot_base: BufferPtr,
    server_region_addr: u64,
    server_region_key: u64,
    file_size: u64,
) -> CResult<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    const SLOT: usize = 0;
    let chunks = total_chunks(file_size, RDMA_CHUNK_SIZE);
    let pattern = Arc::new(Pattern::new());
    let mut completions = Vec::new();
    let started = Instant::now();

    for seq in 0..chunks {
        let len = chunk_len(file_size, seq, RDMA_CHUNK_SIZE);
        let slot_off = SLOT * RDMA_CHUNK_SIZE;
        let data = slot_base.slot(slot_off, len);
        let crc = prepare_put_chunk(Arc::clone(&pattern), data, seq).await?;

        let local = RegisteredSlice::new(region, slot_off, len).map_err(err_str)?;
        let remote = RemoteRegion {
            addr: server_region_addr + slot_off as u64,
            len,
            key: server_region_key,
        };
        ep.post_write(local, remote, SLOT as u64).map_err(err_str)?;

        let mut transferred = None;
        while transferred.is_none() {
            completions.clear();
            ep.poll_completions(&mut completions).map_err(err_str)?;
            for completion in completions.drain(..) {
                if completion.ctx as usize != SLOT {
                    return Err(format!("invalid completion ctx: {}", completion.ctx));
                }
                let value = completion.result.map_err(err_str)?;
                transferred = Some(value);
            }
            if transferred.is_none() {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
        let transferred = transferred.expect("set above");
        if transferred != len {
            return Err(format!(
                "short RDMA write for seq {seq}: {transferred}/{len}"
            ));
        }

        let chunk = format!("CHUNK {seq} {SLOT} {len} {crc:08x}\n");
        writer.write_all(chunk.as_bytes()).await.map_err(err_str)?;
        writer.flush().await.map_err(err_str)?;

        let line = read_response(reader).await?;
        let rest = line
            .strip_prefix("ACK ")
            .ok_or_else(|| format!("unexpected ACK line: {line}"))?;
        let slot = rest.trim().parse::<usize>().map_err(err_str)?;
        if slot != SLOT {
            return Err(format!("unexpected ACK for slot {slot}"));
        }
    }

    writer.write_all(b"DONE\n").await.map_err(err_str)?;
    writer.flush().await.map_err(err_str)?;
    let response = read_response(reader).await?;
    if !response.starts_with("OK ") {
        return Err(format!("unexpected finish response: {response}"));
    }
    let report = TransferReport::new(file_size, started);
    println!(
        "rdma put: {} bytes in {:.3}s ({:.1} MiB/s)",
        report.bytes,
        report.elapsed.as_secs_f64(),
        report.mib_per_sec()
    );
    Ok(())
}
async fn verify_get_chunk(
    pattern: Arc<Pattern>,
    data: SlotPtr,
    seq: u64,
    server_crc: u32,
) -> CResult<()> {
    let outcome = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let slice = data.as_slice();
        let crc = crc32c(slice);
        if crc != server_crc {
            return Err(format!(
                "chunk {seq} crc mismatch: server={server_crc:08x}, client={crc:08x}"
            ));
        }
        pattern.verify(slice, seq * RDMA_CHUNK_SIZE as u64)
    })
    .await
    .map_err(err_str)?;
    outcome.map_err(|err| format!("chunk {seq} verify failed: {err}"))
}

#[allow(clippy::too_many_arguments)]
async fn client_get<R, W>(
    reader: &mut ControlReader<R>,
    writer: &mut W,
    ep: &mut LibfabricEndpoint,
    region: &MemoryRegion,
    slot_base: BufferPtr,
    server_region_addr: u64,
    server_region_key: u64,
    file_size: u64,
) -> CResult<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    const SLOT: usize = 0;
    let chunks = total_chunks(file_size, RDMA_CHUNK_SIZE);
    let pattern = Arc::new(Pattern::new());
    let mut completions = Vec::new();
    let started = Instant::now();

    for seq in 0..chunks {
        let len = chunk_len(file_size, seq, RDMA_CHUNK_SIZE);
        let request = format!("REQ {seq} {SLOT} {len}\n");
        writer
            .write_all(request.as_bytes())
            .await
            .map_err(err_str)?;
        writer.flush().await.map_err(err_str)?;

        let line = reader.read_line().await?;
        if line.starts_with("ERR") {
            return Err(line);
        }
        let rest = line
            .strip_prefix("READY ")
            .ok_or_else(|| format!("unexpected line: {line}"))?;
        let tokens: Vec<&str> = rest.split_whitespace().collect();
        let (ready_seq, slot, ready_len, server_crc) = match tokens.as_slice() {
            [seq_s, slot_s, len_s, crc_s] => {
                let ready_seq = parse_u64(seq_s, "seq")?;
                let slot = slot_s.parse::<usize>().map_err(err_str)?;
                let ready_len = len_s.parse::<usize>().map_err(err_str)?;
                let crc = u32::from_str_radix(crc_s, 16).map_err(err_str)?;
                (ready_seq, slot, ready_len, crc)
            }
            _ => return Err(format!("unexpected READY line: {line}")),
        };
        if ready_seq != seq || slot != SLOT || ready_len != len {
            return Err(format!(
                "unexpected READY for seq={seq} slot={SLOT} len={len}: got seq={ready_seq} slot={slot} len={ready_len}"
            ));
        }

        let slot_off = SLOT * RDMA_CHUNK_SIZE;
        let local = RegisteredSlice::new(region, slot_off, len).map_err(err_str)?;
        let remote = RemoteRegion {
            addr: server_region_addr + slot_off as u64,
            len,
            key: server_region_key,
        };
        ep.post_read(local, remote, SLOT as u64).map_err(err_str)?;

        let mut transferred = None;
        while transferred.is_none() {
            completions.clear();
            ep.poll_completions(&mut completions).map_err(err_str)?;
            for completion in completions.drain(..) {
                if completion.ctx as usize != SLOT {
                    return Err(format!("invalid completion ctx: {}", completion.ctx));
                }
                let value = completion.result.map_err(err_str)?;
                transferred = Some(value);
            }
            if transferred.is_none() {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
        let transferred = transferred.expect("set above");
        if transferred != len {
            return Err(format!(
                "short RDMA read for seq {seq}: {transferred}/{len}"
            ));
        }

        let data = slot_base.slot(slot_off, len);
        verify_get_chunk(Arc::clone(&pattern), data, seq, server_crc).await?;

        let done = format!("DONE {SLOT}\n");
        writer.write_all(done.as_bytes()).await.map_err(err_str)?;
        writer.flush().await.map_err(err_str)?;
    }

    writer.write_all(b"FINISH\n").await.map_err(err_str)?;
    writer.flush().await.map_err(err_str)?;
    let response = read_response(reader).await?;
    if !response.starts_with("OK ") {
        return Err(format!("unexpected finish response: {response}"));
    }
    let report = TransferReport::new(file_size, started);
    println!(
        "rdma get: {} bytes in {:.3}s ({:.1} MiB/s)",
        report.bytes,
        report.elapsed.as_secs_f64(),
        report.mib_per_sec()
    );
    Ok(())
}
enum Op {
    Put { size: u64 },
    Get,
}

async fn run(connect: &str, path: &str, node: &str, op: Op) -> CResult<()> {
    let stream = TcpStream::connect(connect).await.map_err(err_str)?;
    stream.set_nodelay(true).map_err(err_str)?;
    let (read_half, mut writer) = stream.into_split();
    let mut reader = ControlReader::new(read_half);

    let request_line = match op {
        Op::Put { size } => format!("PUT {path} {size}\n"),
        Op::Get => format!("GET {path}\n"),
    };
    writer
        .write_all(request_line.as_bytes())
        .await
        .map_err(err_str)?;
    writer.flush().await.map_err(err_str)?;

    let response = read_response(&mut reader).await?;
    let handshake = parse_handshake(&response)?;
    let file_size = handshake.file_len;

    let domain = LibfabricDomain::open_with_node(node).map_err(err_str)?;
    let mut ep = domain
        .create_endpoint(TX_DEPTH, RX_DEPTH)
        .map_err(err_str)?;
    let mut buf = AlignedBuffer::new(RDMA_RING_SLOTS * RDMA_CHUNK_SIZE).map_err(err_str)?;
    // SAFETY: `buf` lives until the matching deregister below, and the control
    // protocol keeps each slot stable while an RMA operation is in flight.
    let region = unsafe {
        domain
            .register(buf.as_mut_slice(), Access::data_plane())
            .map_err(err_str)?
    };
    let slot_base = BufferPtr::new(buf.as_ptr() as *mut u8);
    let server_addr = EndpointAddr::from_bytes(handshake.ep_addr.clone());

    let transfer = async {
        ep.connect(&server_addr, HANDSHAKE_TIMEOUT_MS)
            .await
            .map_err(err_str)?;
        match op {
            Op::Put { .. } => {
                client_put(
                    &mut reader,
                    &mut writer,
                    &mut ep,
                    &region,
                    slot_base,
                    handshake.region_addr,
                    handshake.region_key,
                    file_size,
                )
                .await
            }
            Op::Get => {
                client_get(
                    &mut reader,
                    &mut writer,
                    &mut ep,
                    &region,
                    slot_base,
                    handshake.region_addr,
                    handshake.region_key,
                    file_size,
                )
                .await
            }
        }
    }
    .await;

    if let Err(err) = &transfer {
        let _ = writer
            .write_all(format!("ERR {}\n", sanitize_message(err)).as_bytes())
            .await;
        let _ = writer.flush().await;
    }
    let shutdown = ep.shutdown();
    let deregister = if shutdown.is_ok() {
        domain.deregister(&region)
    } else {
        Ok(())
    };
    let cleanup = match (shutdown, deregister) {
        (Err(err), _) => Err(format!("shutdown failed: {err}")),
        (Ok(()), Err(err)) => Err(format!("deregister failed: {err}")),
        (Ok(()), Ok(())) => Ok(()),
    };
    if cleanup.is_ok() {
        drop(buf);
    } else {
        eprintln!("RDMA cleanup failed; retaining registered buffer allocation");
        std::mem::forget(buf);
    }
    match (transfer, cleanup) {
        (Err(err), _) => Err(err),
        (Ok(()), Err(err)) => Err(err),
        (Ok(()), Ok(())) => Ok(()),
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprintln!(
            "usage:\n  rdma_file_client put --connect <addr> --node <ip> --path <file> --size <bytes>\n  rdma_file_client get --connect <addr> --node <ip> --path <file>"
        );
        std::process::exit(2);
    }
    let node = parse_arg(&args, "--node")
        .or_else(|_| std::env::var("LIBFABRIC_NODE"))
        .unwrap_or_else(|_| "127.0.0.1".to_string());
    let connect = match parse_arg(&args, "--connect") {
        Ok(value) => value,
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    };
    let path = match parse_arg(&args, "--path") {
        Ok(value) => value,
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    };
    let op = match args[0].as_str() {
        "put" => {
            match parse_arg(&args, "--size").and_then(|value| common::parse_u64(&value, "size")) {
                Ok(size) => Op::Put { size },
                Err(err) => {
                    eprintln!("{err}");
                    std::process::exit(2);
                }
            }
        }
        "get" => Op::Get,
        other => {
            eprintln!("unknown command: {other}");
            std::process::exit(2);
        }
    };
    if let Err(err) = run(&connect, &path, &node, op).await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}
