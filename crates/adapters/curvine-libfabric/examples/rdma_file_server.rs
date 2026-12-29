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

//! RDMA file server backed by `curvine-libfabric`.
//!
//! The TCP control channel bootstraps the libfabric endpoint and exchanges the
//! server's registered buffer descriptor. All file data moves over one-sided
//! RDMA RMA: PUT uses client WRITE into the server's buffer, GET uses client
//! READ from the server's buffer. CRC checking and file I/O run on the blocking
//! pool so control messages and RMA progress stay pipelined.
//!
//! Control protocol (one line per message):
//! * client: `PUT <path> <size>` / `GET <path>`
//! * server: `OK <file_len> <ep_addr_hex> <region_addr> <region_key> <region_len> <slots> <chunk>`
//! * PUT: client `CHUNK <seq> <slot> <len> <crc32c>` → server `ACK <slot>`
//! * GET: client `REQ <seq> <slot> <len>` → server `READY <seq> <slot> <len> <crc32c>`
//!   then client `DONE <slot>`
//! * finish: client `DONE` (PUT) or `FINISH` (GET) → server `OK <file_len>`

#[path = "common/mod.rs"]
mod common;

use common::{
    chunk_len, hex_encode, sanitize_message, total_chunks, BufferPtr, ControlReader, RootDir,
    SlotPtr, StagedFile, RDMA_CHUNK_SIZE, RDMA_RING_SLOTS,
};
use crc32c::crc32c;
use curvine_libfabric::{LibfabricDomain, LibfabricEndpoint};
use curvine_rdma::{Access, AlignedBuffer, RdmaEndpoint};
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::JoinHandle;

const TX_DEPTH: usize = 64;
const RX_DEPTH: usize = 16;
const HANDSHAKE_TIMEOUT_MS: u64 = 30_000;
const POLL_INTERVAL: Duration = Duration::from_micros(100);
const PUT_RETRY_DELAY: Duration = Duration::from_millis(1);
const PUT_ARRIVAL_TIMEOUT_MS: u64 = 30_000;

type SResult<T> = Result<T, String>;

fn err_str(error: impl std::fmt::Display) -> String {
    sanitize_message(&error.to_string())
}

fn parse_arg(args: &[String], flag: &str) -> Result<String, String> {
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|index| args.get(index + 1).cloned())
        .ok_or_else(|| format!("missing required argument {flag}"))
}

async fn send_line<W: AsyncWrite + Unpin>(writer: &mut W, line: &str) -> SResult<()> {
    writer.write_all(line.as_bytes()).await.map_err(err_str)?;
    writer.flush().await.map_err(err_str)
}

async fn flush_outbox<W: AsyncWrite + Unpin>(writer: &mut W, outbox: &mut String) -> SResult<()> {
    if outbox.is_empty() {
        return Ok(());
    }
    writer.write_all(outbox.as_bytes()).await.map_err(err_str)?;
    writer.flush().await.map_err(err_str)?;
    outbox.clear();
    Ok(())
}

async fn verify_put_chunk(
    ep: &mut LibfabricEndpoint,
    data: SlotPtr,
    expected_crc: u32,
    seq: u64,
) -> SResult<()> {
    let deadline = Instant::now() + Duration::from_millis(PUT_ARRIVAL_TIMEOUT_MS);
    let mut completions = Vec::new();
    loop {
        let actual = tokio::task::spawn_blocking(move || crc32c(data.as_slice()))
            .await
            .map_err(err_str)?;
        if actual == expected_crc {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "chunk {seq} crc mismatch after timeout: client={expected_crc:08x}, server={actual:08x}"
            ));
        }
        completions.clear();
        ep.poll_completions(&mut completions).map_err(err_str)?;
        tokio::time::sleep(PUT_RETRY_DELAY).await;
    }
}

fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !buf.is_empty() {
        match file.read_at(buf, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected end of file",
                ))
            }
            Ok(n) => {
                let (_, rest) = buf.split_at_mut(n);
                buf = rest;
                offset += n as u64;
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

enum Request {
    Put { size: u64, staged: StagedFile },
    Get { file: Arc<File>, size: u64 },
}

struct PutWriteJob {
    seq: u64,
    slot: usize,
    data: SlotPtr,
}

struct PutWriteResult {
    seq: u64,
    slot: usize,
    outcome: Result<(), String>,
}

async fn serve_put<R, W>(
    control: &mut ControlReader<R>,
    writer: &mut W,
    ep: &mut LibfabricEndpoint,
    staged: &mut StagedFile,
    slot_base: BufferPtr,
    file_size: u64,
) -> SResult<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let chunks = total_chunks(file_size, RDMA_CHUNK_SIZE);
    let (write_tx, mut write_rx) = unbounded_channel::<PutWriteJob>();
    let (done_tx, mut done_rx) = unbounded_channel::<PutWriteResult>();
    let mut writer_file = staged.file().try_clone().map_err(err_str)?;
    let writer_handle = tokio::task::spawn_blocking(move || {
        while let Some(job) = write_rx.blocking_recv() {
            let outcome = writer_file.write_all(job.data.as_slice()).map_err(err_str);
            let failed = outcome.is_err();
            let _ = done_tx.send(PutWriteResult {
                seq: job.seq,
                slot: job.slot,
                outcome,
            });
            if failed {
                break;
            }
        }
    });

    let mut completions = Vec::new();
    let mut next_seq = 0u64;
    let mut pending_writes = 0usize;
    let mut slot_in_use = [false; RDMA_RING_SLOTS];
    let mut done_received = false;
    let mut outbox = String::new();

    let loop_result: SResult<()> = 'serve: loop {
        if let Err(err) = flush_outbox(writer, &mut outbox).await {
            break 'serve Err(err);
        }
        while let Ok(result) = done_rx.try_recv() {
            pending_writes = match pending_writes.checked_sub(1) {
                Some(value) => value,
                None => break 'serve Err("unexpected PUT write result".to_string()),
            };
            if result.slot >= RDMA_RING_SLOTS || !slot_in_use[result.slot] {
                break 'serve Err(format!("unexpected PUT result for slot {}", result.slot));
            }
            slot_in_use[result.slot] = false;
            match result.outcome {
                Ok(()) => outbox.push_str(&format!("ACK {}\n", result.slot)),
                Err(message) => {
                    break 'serve Err(format!("chunk {} write failed: {message}", result.seq))
                }
            }
        }
        if !outbox.is_empty() {
            if let Err(err) = flush_outbox(writer, &mut outbox).await {
                break 'serve Err(err);
            }
        }
        if done_received && next_seq == chunks && pending_writes == 0 {
            break 'serve Ok(());
        }

        completions.clear();
        if let Err(err) = ep.poll_completions(&mut completions) {
            break 'serve Err(err_str(err));
        }

        tokio::select! {
            line = control.read_line() => {
                let line = match line {
                    Ok(line) => line,
                    Err(err) => break 'serve Err(err),
                };
                let tokens: Vec<&str> = line.split_whitespace().collect();
                match tokens.as_slice() {
                    ["CHUNK", seq_s, slot_s, len_s, crc_s] => {
                        let seq = match common::parse_u64(seq_s, "seq") {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err),
                        };
                        let slot = match slot_s.parse::<usize>() {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err_str(err)),
                        };
                        let len = match len_s.parse::<usize>() {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err_str(err)),
                        };
                        let crc = match u32::from_str_radix(crc_s, 16) {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err_str(err)),
                        };
                        if seq != next_seq {
                            break 'serve Err(format!(
                                "chunk out of order: expected {next_seq}, got {seq}"
                            ));
                        }
                        if slot >= RDMA_RING_SLOTS {
                            break 'serve Err(format!("invalid slot: {slot}"));
                        }
                        if slot_in_use[slot] {
                            break 'serve Err(format!("slot {slot} is already in use"));
                        }
                        let expected_len = chunk_len(file_size, seq, RDMA_CHUNK_SIZE);
                        if len != expected_len {
                            break 'serve Err(format!(
                                "invalid chunk length for seq {seq}: expected {expected_len}, got {len}"
                            ));
                        }
                        let slot_off = slot * RDMA_CHUNK_SIZE;
                        // SAFETY: `slot_base` stays valid until the writer worker is awaited.
                        let data = slot_base.slot(slot_off, len);
                        slot_in_use[slot] = true;
                        if let Err(err) = verify_put_chunk(ep, data, crc, seq).await {
                            break 'serve Err(err);
                        }
                        next_seq += 1;
                        pending_writes += 1;
                        if let Err(err) = write_tx.send(PutWriteJob { seq, slot, data }) {
                            break 'serve Err(format!("PUT writer channel closed: {err}"));
                        }
                    }
                    ["DONE"] => {
                        if next_seq != chunks || pending_writes != 0 {
                            break 'serve Err(format!(
                                "DONE before all chunks completed: {next_seq}/{chunks}, pending={pending_writes}"
                            ));
                        }
                        done_received = true;
                    }
                    _ => break 'serve Err(format!("unexpected control line: {line}")),
                }
            }
            result = done_rx.recv() => {
                match result {
                    Some(result) => {
                        pending_writes = match pending_writes.checked_sub(1) {
                            Some(value) => value,
                            None => break 'serve Err("unexpected PUT write result".to_string()),
                        };
                        if result.slot >= RDMA_RING_SLOTS || !slot_in_use[result.slot] {
                            break 'serve Err(format!(
                                "unexpected PUT result for slot {}",
                                result.slot
                            ));
                        }
                        slot_in_use[result.slot] = false;
                        match result.outcome {
                            Ok(()) => outbox.push_str(&format!("ACK {}\n", result.slot)),
                            Err(message) => {
                                break 'serve Err(format!(
                                    "chunk {} write failed: {message}",
                                    result.seq
                                ))
                            }
                        }
                    }
                    None => break 'serve Err("PUT writer channel closed".to_string()),
                }
            }
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    };

    drop(write_tx);
    let _ = writer_handle.await;
    loop_result?;
    staged.commit()?;
    send_line(writer, &format!("OK {file_size}\n")).await
}
struct GetTaskResult {
    seq: u64,
    slot: usize,
    len: usize,
    outcome: Result<u32, String>,
}

struct GetJob {
    seq: u64,
    slot: usize,
    len: usize,
    data: SlotPtr,
}

struct GetReadResult {
    seq: u64,
    slot: usize,
    len: usize,
    data: SlotPtr,
    outcome: Result<(), String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GetSlotPhase {
    Free,
    Reading,
    Ready,
}

struct GetState {
    next_seq: u64,
    in_flight: usize,
    slot_phase: [GetSlotPhase; RDMA_RING_SLOTS],
    outbox: String,
}

impl GetState {
    fn apply_result(&mut self, result: GetTaskResult) -> SResult<()> {
        self.in_flight = self
            .in_flight
            .checked_sub(1)
            .ok_or_else(|| "unexpected GET task result".to_string())?;
        if result.slot >= RDMA_RING_SLOTS || self.slot_phase[result.slot] != GetSlotPhase::Reading {
            return Err(format!("unexpected GET result for slot {}", result.slot));
        }
        match result.outcome {
            Ok(crc) => {
                self.outbox.push_str(&format!(
                    "READY {} {} {} {:08x}\n",
                    result.seq, result.slot, result.len, crc
                ));
                self.slot_phase[result.slot] = GetSlotPhase::Ready;
                Ok(())
            }
            Err(message) => Err(format!("chunk {} read failed: {message}", result.seq)),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_get<R, W>(
    control: &mut ControlReader<R>,
    writer: &mut W,
    ep: &mut LibfabricEndpoint,
    file: &Arc<File>,
    slot_base: BufferPtr,
    file_size: u64,
) -> SResult<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let chunks = total_chunks(file_size, RDMA_CHUNK_SIZE);
    let (tx, mut rx) = unbounded_channel::<GetTaskResult>();
    let (job_tx, mut job_rx) = unbounded_channel::<GetJob>();
    let (read_tx, mut read_rx) = unbounded_channel::<GetReadResult>();
    let reader_file = Arc::clone(file);
    // Single reader worker: file reads are strictly serial in request order.
    let reader_handle = tokio::task::spawn_blocking(move || {
        while let Some(job) = job_rx.blocking_recv() {
            let mut data = job.data;
            let outcome = read_exact_at(
                &reader_file,
                data.as_mut_slice(),
                job.seq * RDMA_CHUNK_SIZE as u64,
            )
            .map_err(err_str);
            let _ = read_tx.send(GetReadResult {
                seq: job.seq,
                slot: job.slot,
                len: job.len,
                data: job.data,
                outcome,
            });
        }
    });
    let mut handles: Vec<JoinHandle<()>> = Vec::new();
    let mut completions = Vec::new();
    let mut state = GetState {
        next_seq: 0,
        in_flight: 0,
        slot_phase: [GetSlotPhase::Free; RDMA_RING_SLOTS],
        outbox: String::new(),
    };

    let loop_result: SResult<()> = 'serve: loop {
        if let Err(err) = flush_outbox(writer, &mut state.outbox).await {
            break 'serve Err(err);
        }
        while let Ok(result) = rx.try_recv() {
            if let Err(err) = state.apply_result(result) {
                break 'serve Err(err);
            }
        }
        if !state.outbox.is_empty() {
            if let Err(err) = flush_outbox(writer, &mut state.outbox).await {
                break 'serve Err(err);
            }
        }

        completions.clear();
        if let Err(err) = ep.poll_completions(&mut completions) {
            break 'serve Err(err_str(err));
        }

        tokio::select! {
            line = control.read_line() => {
                let line = match line {
                    Ok(line) => line,
                    Err(err) => break 'serve Err(err),
                };
                let tokens: Vec<&str> = line.split_whitespace().collect();
                match tokens.as_slice() {
                    ["REQ", seq_s, slot_s, len_s] => {
                        let seq = match common::parse_u64(seq_s, "seq") {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err),
                        };
                        let slot = match slot_s.parse::<usize>() {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err_str(err)),
                        };
                        let len = match len_s.parse::<usize>() {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err_str(err)),
                        };
                        if seq != state.next_seq {
                            break 'serve Err(format!(
                                "request out of order: expected {}, got {seq}",
                                state.next_seq
                            ));
                        }
                        if slot >= RDMA_RING_SLOTS {
                            break 'serve Err(format!("invalid slot: {slot}"));
                        }
                        if state.slot_phase[slot] != GetSlotPhase::Free {
                            break 'serve Err(format!("slot {slot} is already in use"));
                        }
                        let expected_len = chunk_len(file_size, seq, RDMA_CHUNK_SIZE);
                        if len != expected_len {
                            break 'serve Err(format!(
                                "invalid chunk length for seq {seq}: expected {expected_len}, got {len}"
                            ));
                        }
                        state.slot_phase[slot] = GetSlotPhase::Reading;
                        state.next_seq += 1;
                        state.in_flight += 1;

                        let slot_off = slot * RDMA_CHUNK_SIZE;
                        let data = slot_base.slot(slot_off, len);
                        if let Err(err) = job_tx.send(GetJob {
                            seq,
                            slot,
                            len,
                            data,
                        }) {
                            break 'serve Err(format!("GET reader closed: {err}"));
                        }
                    }
                    ["DONE", slot_s] => {
                        let slot = match slot_s.parse::<usize>() {
                            Ok(value) => value,
                            Err(err) => break 'serve Err(err_str(err)),
                        };
                        if slot >= RDMA_RING_SLOTS
                            || state.slot_phase[slot] != GetSlotPhase::Ready
                        {
                            break 'serve Err(format!(
                                "invalid DONE for slot {slot}: chunk is not ready"
                            ));
                        }
                        state.slot_phase[slot] = GetSlotPhase::Free;
                    }
                    ["FINISH"] => {
                        if state.next_seq != chunks {
                            break 'serve Err(format!(
                                "finish before all chunks requested: {}/{}",
                                state.next_seq, chunks
                            ));
                        }
                        if state
                            .slot_phase
                            .iter()
                            .any(|&phase| phase != GetSlotPhase::Free)
                        {
                            break 'serve Err("finish while chunks are still in flight".to_string());
                        }
                        if state.in_flight != 0 {
                            break 'serve Err("finish while reads are still running".to_string());
                        }
                        break 'serve Ok(());
                    }
                    _ => break 'serve Err(format!("unexpected control line: {line}")),
                }
            }
            result = read_rx.recv() => {
                match result {
                    Some(result) => {
                        let GetReadResult {
                            seq,
                            slot,
                            len,
                            data,
                            outcome,
                        } = result;
                        match outcome {
                            Ok(()) => {
                                let tx = tx.clone();
                                handles.push(tokio::task::spawn_blocking(move || {
                                    let outcome = Ok(crc32c(data.as_slice()));
                                    let _ = tx.send(GetTaskResult {
                                        seq,
                                        slot,
                                        len,
                                        outcome,
                                    });
                                }));
                            }
                            Err(message) => {
                                break 'serve Err(format!("chunk {seq} read failed: {message}"));
                            }
                        }
                    }
                    None => break 'serve Err("GET reader channel closed".to_string()),
                }
            }
            result = rx.recv() => {
                match result {
                    Some(result) => {
                        if let Err(err) = state.apply_result(result) {
                            break 'serve Err(err);
                        }
                    }
                    None => break 'serve Err("GET worker channel closed".to_string()),
                }
            }
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    };

    drop(job_tx);
    let _ = reader_handle.await;
    for handle in handles {
        let _ = handle.await;
    }

    loop_result?;
    send_line(writer, &format!("OK {file_size}\n")).await
}

async fn handle_connection(
    stream: TcpStream,
    root: Arc<RootDir>,
    domain: Arc<LibfabricDomain>,
) -> SResult<()> {
    stream.set_nodelay(true).map_err(err_str)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut control = ControlReader::new(read_half);

    let first = control.read_line().await?;
    let request_result: SResult<Request> = (|| {
        let tokens: Vec<&str> = first.split_whitespace().collect();
        match tokens.as_slice() {
            ["PUT", rel, size] => {
                let size = common::parse_u64(size, "size")?;
                let staged = root.prepare_put(rel)?;
                Ok(Request::Put { size, staged })
            }
            ["GET", rel] => {
                let file = root.open_read(rel)?;
                let size = file.metadata().map_err(err_str)?.len();
                Ok(Request::Get {
                    file: Arc::new(file),
                    size,
                })
            }
            _ => Err(format!("unknown command: {first}")),
        }
    })();
    let request = match request_result {
        Ok(request) => request,
        Err(err) => {
            send_line(
                &mut write_half,
                &format!("ERR {}\n", sanitize_message(&err)),
            )
            .await?;
            return Ok(());
        }
    };

    let file_size = match &request {
        Request::Put { size, .. } => *size,
        Request::Get { size, .. } => *size,
    };

    let mut ep = domain
        .create_endpoint(TX_DEPTH, RX_DEPTH)
        .map_err(err_str)?;
    let mut buf = AlignedBuffer::new(RDMA_RING_SLOTS * RDMA_CHUNK_SIZE).map_err(err_str)?;
    // SAFETY: `buf` lives until the matching deregister below, and all RMA
    // operations on its slots are ordered by the control protocol.
    let region = unsafe {
        domain
            .register(buf.as_mut_slice(), Access::data_plane())
            .map_err(err_str)?
    };
    let slot_base = BufferPtr::new(buf.as_ptr() as *mut u8);

    let ep_addr = ep.local_addr().map_err(err_str)?;
    let handshake = format!(
        "OK {file_size} {} {} {} {} {} {}\n",
        hex_encode(ep_addr.as_bytes()),
        region.addr,
        region.key,
        region.len,
        RDMA_RING_SLOTS,
        RDMA_CHUNK_SIZE
    );
    let mut request = request;
    let result = async {
        send_line(&mut write_half, &handshake).await?;
        ep.accept(HANDSHAKE_TIMEOUT_MS).await.map_err(err_str)?;
        match &mut request {
            Request::Put { staged, size } => {
                serve_put(
                    &mut control,
                    &mut write_half,
                    &mut ep,
                    staged,
                    slot_base,
                    *size,
                )
                .await
            }
            Request::Get { file, size } => {
                serve_get(
                    &mut control,
                    &mut write_half,
                    &mut ep,
                    file,
                    slot_base,
                    *size,
                )
                .await
            }
        }
    }
    .await;

    if let Err(err) = &result {
        let _ = send_line(&mut write_half, &format!("ERR {}\n", sanitize_message(err))).await;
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
    match (result, cleanup) {
        (Err(err), _) => Err(err),
        (Ok(()), Err(err)) => Err(err),
        (Ok(()), Ok(())) => Ok(()),
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let root = match parse_arg(&args, "--root") {
        Ok(value) => PathBuf::from(value),
        Err(err) => {
            eprintln!("{err}\nusage: rdma_file_server --node <ip> --root <dir> --listen <addr>");
            std::process::exit(2);
        }
    };
    let node = parse_arg(&args, "--node")
        .or_else(|_| std::env::var("LIBFABRIC_NODE"))
        .unwrap_or_else(|_| "127.0.0.1".to_string());
    let listen = parse_arg(&args, "--listen").unwrap_or_else(|_| "127.0.0.1:9200".to_string());
    if let Err(err) = fs::create_dir_all(&root) {
        eprintln!("cannot create root {}: {err}", root.display());
        std::process::exit(1);
    }
    let root_dir = match RootDir::open(&root) {
        Ok(root_dir) => Arc::new(root_dir),
        Err(err) => {
            eprintln!("cannot open root: {err}");
            std::process::exit(1);
        }
    };
    let domain = match LibfabricDomain::open_with_node(&node) {
        Ok(domain) => Arc::new(domain),
        Err(err) => {
            eprintln!("open libfabric domain for node {node} failed: {err}");
            std::process::exit(1);
        }
    };
    let listener = match TcpListener::bind(&listen).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("bind {listen} failed: {err}");
            std::process::exit(1);
        }
    };
    let local = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or(listen);
    println!(
        "rdma_file_server listening on {local}, node={node}, root={}",
        root.display()
    );
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let root = root_dir.clone();
                let domain = domain.clone();
                tokio::spawn(async move {
                    if let Err(err) = handle_connection(stream, root, domain).await {
                        eprintln!("connection {peer} failed: {err}");
                    }
                });
            }
            Err(err) => eprintln!("accept failed: {err}"),
        }
    }
}
