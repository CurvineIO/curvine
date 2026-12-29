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

//! Client for the tokio TCP file server.

#[path = "common/mod.rs"]
mod common;

use common::{chunk_len, Pattern, TransferReport, CHUNK_SIZE};
use crc32c::crc32c_append;
use std::time::Instant;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

type IoResult<T> = Result<T, String>;

fn map_err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn parse_arg(args: &[String], flag: &str) -> Result<String, String> {
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|index| args.get(index + 1).cloned())
        .ok_or_else(|| format!("missing required argument {flag}"))
}

async fn read_response<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> IoResult<String> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await.map_err(map_err)?;
    if n == 0 {
        return Err("server closed the connection".to_string());
    }
    let trimmed = line.trim().to_string();
    if let Some(message) = trimmed.strip_prefix("ERR ") {
        return Err(format!("server error: {message}"));
    }
    Ok(trimmed)
}

async fn run_put(connect: &str, path: &str, size: u64) -> IoResult<()> {
    let stream = TcpStream::connect(connect).await.map_err(map_err)?;
    stream.set_nodelay(true).map_err(map_err)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    write_half
        .write_all(format!("PUT {path} {size}\n").as_bytes())
        .await
        .map_err(map_err)?;
    write_half.flush().await.map_err(map_err)?;

    let pattern = Pattern::new();
    let mut buffer = vec![0u8; CHUNK_SIZE];
    let mut crc = 0u32;
    let started = Instant::now();
    let chunks = common::total_chunks(size, CHUNK_SIZE);
    for seq in 0..chunks {
        let len = chunk_len(size, seq, CHUNK_SIZE);
        let offset = seq * CHUNK_SIZE as u64;
        pattern.fill(&mut buffer[..len], offset);
        crc = crc32c_append(crc, &buffer[..len]);
        write_half
            .write_all(&buffer[..len])
            .await
            .map_err(map_err)?;
    }
    write_half
        .write_all(&(crc as u64).to_be_bytes())
        .await
        .map_err(map_err)?;
    write_half.flush().await.map_err(map_err)?;

    let response = read_response(&mut reader).await?;
    if !response.starts_with("OK ") {
        return Err(format!("unexpected response: {response}"));
    }
    let report = TransferReport::new(size, started);
    println!(
        "put {path}: {} bytes in {:.3}s ({:.1} MiB/s), crc={crc:08x}",
        report.bytes,
        report.elapsed.as_secs_f64(),
        report.mib_per_sec()
    );
    Ok(())
}

async fn run_get(connect: &str, path: &str) -> IoResult<()> {
    let stream = TcpStream::connect(connect).await.map_err(map_err)?;
    stream.set_nodelay(true).map_err(map_err)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    write_half
        .write_all(format!("GET {path}\n").as_bytes())
        .await
        .map_err(map_err)?;
    write_half.flush().await.map_err(map_err)?;

    let response = read_response(&mut reader).await?;
    let tokens: Vec<&str> = response.split_whitespace().collect();
    let size = match tokens.as_slice() {
        ["OK", size] => size.parse::<u64>().map_err(map_err)?,
        _ => return Err(format!("unexpected response: {response}")),
    };

    let pattern = Pattern::new();
    let mut buffer = vec![0u8; CHUNK_SIZE];
    let mut crc = 0u32;
    let started = Instant::now();
    let chunks = common::total_chunks(size, CHUNK_SIZE);
    for seq in 0..chunks {
        let len = chunk_len(size, seq, CHUNK_SIZE);
        let offset = seq * CHUNK_SIZE as u64;
        reader
            .read_exact(&mut buffer[..len])
            .await
            .map_err(map_err)?;
        pattern.verify(&buffer[..len], offset)?;
        crc = crc32c_append(crc, &buffer[..len]);
    }

    let mut trailer = [0u8; 8];
    reader.read_exact(&mut trailer).await.map_err(map_err)?;
    let expected = u64::from_be_bytes(trailer) as u32;
    if expected != crc {
        return Err(format!(
            "crc mismatch: server={expected:08x} client={crc:08x}"
        ));
    }
    let report = TransferReport::new(size, started);
    println!(
        "get {path}: {} bytes in {:.3}s ({:.1} MiB/s), crc={crc:08x}",
        report.bytes,
        report.elapsed.as_secs_f64(),
        report.mib_per_sec()
    );
    Ok(())
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprintln!(
            "usage:\n  tcp_file_client put --connect <addr> --path <file> --size <bytes>\n  tcp_file_client get --connect <addr> --path <file>"
        );
        std::process::exit(2);
    }
    let result = match args[0].as_str() {
        "put" => {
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
            let size = match parse_arg(&args, "--size")
                .and_then(|value| common::parse_u64(&value, "size"))
            {
                Ok(value) => value,
                Err(err) => {
                    eprintln!("{err}");
                    std::process::exit(2);
                }
            };
            run_put(&connect, &path, size).await
        }
        "get" => {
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
            run_get(&connect, &path).await
        }
        other => Err(format!("unknown command: {other}")),
    };
    if let Err(err) = result {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}
