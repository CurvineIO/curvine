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

//! tokio TCP file server: `PUT <path> <size>` and `GET <path>`.
//!
//! Wire format (line based header, big-endian trailer):
//! * `PUT <path> <size>\n` → raw bytes + `u64 BE` crc32c trailer → `OK <crc>\n`
//! * `GET <path>\n` → `OK <size>\n` → raw bytes + `u64 BE` crc32c trailer

#[path = "common/mod.rs"]
mod common;

use common::{sanitize_message, ControlReader, RootDir, StagedFile, CHUNK_SIZE};
use crc32c::crc32c_append;
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

type IoResult<T> = Result<T, String>;

fn map_err(error: impl std::fmt::Display) -> String {
    sanitize_message(&error.to_string())
}

async fn send_line<W: tokio::io::AsyncWrite + Unpin>(writer: &mut W, line: &str) -> IoResult<()> {
    writer.write_all(line.as_bytes()).await.map_err(map_err)?;
    writer.flush().await.map_err(map_err)
}

async fn handle_put<R, W>(
    reader: &mut ControlReader<R>,
    writer: &mut W,
    mut staged: StagedFile,
    size: u64,
) -> IoResult<()>
where
    R: AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut file = tokio::fs::File::from_std(staged.file().try_clone().map_err(map_err)?);
    let mut buffer = vec![0u8; CHUNK_SIZE];
    let mut remaining = size;
    let mut crc = 0u32;
    while remaining > 0 {
        let want = remaining.min(buffer.len() as u64) as usize;
        reader
            .read_exact(&mut buffer[..want])
            .await
            .map_err(map_err)?;
        crc = crc32c_append(crc, &buffer[..want]);
        file.write_all(&buffer[..want]).await.map_err(map_err)?;
        remaining -= want as u64;
    }
    file.flush().await.map_err(map_err)?;
    drop(file);

    let mut trailer = [0u8; 8];
    reader.read_exact(&mut trailer).await.map_err(map_err)?;
    let expected_u64 = u64::from_be_bytes(trailer);
    if expected_u64 > u32::MAX as u64 {
        send_line(writer, "ERR invalid crc trailer\n").await?;
        return Ok(());
    }
    let expected = expected_u64 as u32;
    if expected != crc {
        send_line(
            writer,
            &format!("ERR crc mismatch: expected {expected:08x}, got {crc:08x}\n"),
        )
        .await?;
        return Ok(());
    }
    tokio::task::spawn_blocking(move || staged.commit())
        .await
        .map_err(map_err)??;
    send_line(writer, &format!("OK {crc:08x}\n")).await
}

async fn handle_get<W>(writer: &mut W, file: File) -> IoResult<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut file = tokio::fs::File::from_std(file);
    let size = file.metadata().await.map_err(map_err)?.len();
    send_line(writer, &format!("OK {size}\n")).await?;

    let mut buffer = vec![0u8; CHUNK_SIZE];
    let mut remaining = size;
    let mut crc = 0u32;
    while remaining > 0 {
        let want = remaining.min(buffer.len() as u64) as usize;
        file.read_exact(&mut buffer[..want])
            .await
            .map_err(map_err)?;
        crc = crc32c_append(crc, &buffer[..want]);
        writer.write_all(&buffer[..want]).await.map_err(map_err)?;
        remaining -= want as u64;
    }
    writer
        .write_all(&(crc as u64).to_be_bytes())
        .await
        .map_err(map_err)?;
    writer.flush().await.map_err(map_err)
}

async fn handle_connection(stream: TcpStream, root: Arc<RootDir>) -> IoResult<()> {
    stream.set_nodelay(true).map_err(map_err)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = ControlReader::new(read_half);
    loop {
        let Some(line) = reader.read_line_opt().await? else {
            return Ok(());
        };
        let trimmed = line.as_str();
        if trimmed.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = trimmed.split_whitespace().collect();
        let result = match tokens.as_slice() {
            ["PUT", rel, size] => {
                let size = match size.parse::<u64>() {
                    Ok(value) => value,
                    Err(_) => {
                        send_line(&mut write_half, "ERR invalid size\n").await?;
                        return Ok(());
                    }
                };
                match root.prepare_put(rel) {
                    Ok(staged) => {
                        if let Err(err) =
                            handle_put(&mut reader, &mut write_half, staged, size).await
                        {
                            let _ = send_line(
                                &mut write_half,
                                &format!("ERR {}\n", sanitize_message(&err)),
                            )
                            .await;
                            return Ok(());
                        }
                        Ok(())
                    }
                    Err(err) => {
                        send_line(
                            &mut write_half,
                            &format!("ERR {}\n", sanitize_message(&err)),
                        )
                        .await?;
                        return Ok(());
                    }
                }
            }
            ["GET", rel] => match root.open_read(rel) {
                Ok(file) => handle_get(&mut write_half, file).await,
                Err(err) => {
                    send_line(
                        &mut write_half,
                        &format!("ERR {}\n", sanitize_message(&err)),
                    )
                    .await?;
                    return Ok(());
                }
            },
            _ => {
                send_line(&mut write_half, "ERR unknown command\n").await?;
                return Ok(());
            }
        };
        result?;
    }
}

fn parse_arg(args: &[String], flag: &str) -> Result<String, String> {
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|index| args.get(index + 1).cloned())
        .ok_or_else(|| format!("missing required argument {flag}"))
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let root = match parse_arg(&args, "--root") {
        Ok(value) => PathBuf::from(value),
        Err(err) => {
            eprintln!("{err}\nusage: tcp_file_server --root <dir> --listen <addr>");
            std::process::exit(2);
        }
    };
    let listen = parse_arg(&args, "--listen").unwrap_or_else(|_| "127.0.0.1:9100".to_string());
    if let Err(err) = fs::create_dir_all(&root) {
        eprintln!("cannot create root {}: {err}", root.display());
        std::process::exit(1);
    }
    let root_dir = match RootDir::open(&root) {
        Ok(root) => Arc::new(root),
        Err(err) => {
            eprintln!("cannot open root: {err}");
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
        "tcp_file_server listening on {local}, root={}",
        root.display()
    );
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let root = root_dir.clone();
                tokio::spawn(async move {
                    if let Err(err) = handle_connection(stream, root).await {
                        eprintln!("connection {peer} failed: {err}");
                    }
                });
            }
            Err(err) => eprintln!("accept failed: {err}"),
        }
    }
}
