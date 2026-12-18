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

#![cfg(feature = "opendal-s3")]

use bytes::BytesMut;
use curvine_fs_api::{FileSystem, Path, Reader, Writer};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_ufs_api::OpendalConf;
use curvine_ufs_opendal::OpendalFileSystem;
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn bypass_proxy() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        std::env::set_var("NO_PROXY", "127.0.0.1,localhost");
        std::env::set_var("no_proxy", "127.0.0.1,localhost");
    });
}

#[derive(Default)]
struct S3State {
    objects: HashMap<String, Vec<u8>>,
    uploads: HashMap<String, (String, BTreeMap<usize, Vec<u8>>)>,
    next_upload_id: usize,
    requests: Vec<String>,
    fail_put_calls: usize,
    fail_complete_calls: usize,
}

#[derive(Clone, Default)]
struct TestS3Server {
    state: Arc<Mutex<S3State>>,
}

impl TestS3Server {
    fn start() -> (u16, Self) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test S3 listener");
        let port = listener.local_addr().unwrap().port();
        let server = Self::default();
        let shared = server.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                let state = shared.state.clone();
                std::thread::spawn(move || serve_connection(stream, state));
            }
        });
        (port, server)
    }

    fn fs_for(&self, port: u16, bucket_path: &str) -> OpendalFileSystem {
        bypass_proxy();
        let path = Path::new(bucket_path).unwrap();
        let conf = HashMap::from([
            (
                "s3.endpoint_url".to_string(),
                format!("http://127.0.0.1:{}", port),
            ),
            ("s3.region_name".to_string(), "us-east-1".to_string()),
            ("s3.credentials.access".to_string(), "test".to_string()),
            ("s3.credentials.secret".to_string(), "test".to_string()),
            (OpendalConf::OPERATION_TIMEOUT.to_string(), "5s".to_string()),
            (OpendalConf::COMMIT_TIMEOUT.to_string(), "5s".to_string()),
        ]);
        OpendalFileSystem::new(&path, conf).unwrap()
    }

    fn object_bytes(&self, key: &str) -> Option<Vec<u8>> {
        self.state.lock().unwrap().objects.get(key).cloned()
    }
}

struct HttpRequest {
    method: String,
    target: String,
    range: Option<(usize, Option<usize>)>,
    body: Vec<u8>,
}

fn read_http_request(reader: &mut BufReader<TcpStream>) -> Option<HttpRequest> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();

    let mut content_length = 0usize;
    let mut chunked = false;
    let mut range = None;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).ok()? == 0 {
            return None;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, val)) = header.split_once(':') {
            let val = val.trim();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = val.parse().ok()?;
            } else if name.eq_ignore_ascii_case("transfer-encoding")
                && val.eq_ignore_ascii_case("chunked")
            {
                chunked = true;
            } else if name.eq_ignore_ascii_case("range") {
                if let Some(spec) = val.strip_prefix("bytes=") {
                    if let Some((s, e)) = spec.split_once('-') {
                        let start = s.parse::<usize>().ok()?;
                        let end = if e.is_empty() {
                            None
                        } else {
                            Some(e.parse::<usize>().ok()?)
                        };
                        range = Some((start, end));
                    }
                }
            }
        }
    }

    let body = if chunked {
        let mut decoded = Vec::new();
        loop {
            let mut size_line = String::new();
            reader.read_line(&mut size_line).ok()?;
            let size_hex = size_line.trim().split(';').next().unwrap_or("");
            let size = usize::from_str_radix(size_hex, 16).ok()?;
            if size == 0 {
                let mut trailer = String::new();
                reader.read_line(&mut trailer).ok()?;
                break;
            }
            let mut buf = vec![0u8; size];
            reader.read_exact(&mut buf).ok()?;
            decoded.extend_from_slice(&buf);
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).ok()?;
        }
        decoded
    } else {
        let mut buf = vec![0u8; content_length];
        reader.read_exact(&mut buf).ok()?;
        buf
    };

    Some(HttpRequest {
        method,
        target,
        range,
        body,
    })
}

fn write_http_response(
    writer: &mut TcpStream,
    status: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> std::io::Result<()> {
    write!(writer, "HTTP/1.1 {}\r\n", status)?;
    for (k, v) in headers {
        write!(writer, "{}: {}\r\n", k, v)?;
    }
    write!(writer, "Content-Length: {}\r\n\r\n", body.len())?;
    writer.write_all(body)
}

fn query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (k == key).then_some(v)
    })
}

fn has_query_flag(query: &str, key: &str) -> bool {
    query
        .split('&')
        .any(|pair| pair.split_once('=').map(|(k, _)| k).unwrap_or(pair) == key)
}

fn parse_completed_part_numbers(xml: &str) -> Vec<usize> {
    let mut parts = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<PartNumber>") {
        let after = &rest[start + "<PartNumber>".len()..];
        if let Some(end) = after.find("</PartNumber>") {
            if let Ok(num) = after[..end].trim().parse::<usize>() {
                parts.push(num);
            }
            rest = &after[end..];
        } else {
            break;
        }
    }
    parts
}

fn serve_connection(stream: TcpStream, state: Arc<Mutex<S3State>>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let mut reader = BufReader::new(stream.try_clone().expect("clone accepted socket"));
    let mut writer = stream;

    while let Some(req) = read_http_request(&mut reader) {
        let (path, query) = req.target.split_once('?').unwrap_or((&req.target, ""));
        let key = path.trim_start_matches('/').to_string();

        let (status, headers, resp_body) = {
            let mut guard = state.lock().unwrap();
            guard
                .requests
                .push(format!("{} {}", req.method, req.target));

            match req.method.as_str() {
                "HEAD" => {
                    if let Some(data) = guard.objects.get(&key) {
                        (
                            "200 OK",
                            vec![
                                ("ETag", "\"etag-obj\"".to_string()),
                                ("x-head-size", data.len().to_string()),
                                ("Content-Length", data.len().to_string()),
                            ],
                            Vec::new(),
                        )
                    } else {
                        ("404 Not Found", vec![], Vec::new())
                    }
                }
                "GET" => {
                    if let Some(data) = guard.objects.get(&key) {
                        match req.range {
                            Some((start, end_opt)) => {
                                if start >= data.len() && !data.is_empty() {
                                    ("416 Range Not Satisfiable", vec![], Vec::new())
                                } else if data.is_empty() {
                                    ("200 OK", vec![], Vec::new())
                                } else {
                                    let end = end_opt.unwrap_or(data.len() - 1).min(data.len() - 1);
                                    let slice = data[start..=end].to_vec();
                                    (
                                        "206 Partial Content",
                                        vec![(
                                            "Content-Range",
                                            format!("bytes {}-{}/{}", start, end, data.len()),
                                        )],
                                        slice,
                                    )
                                }
                            }
                            None => ("200 OK", vec![], data.clone()),
                        }
                    } else {
                        ("404 Not Found", vec![], Vec::new())
                    }
                }
                "POST" if has_query_flag(query, "uploads") => {
                    guard.next_upload_id += 1;
                    let upload_id = format!("upload-{}", guard.next_upload_id);
                    guard
                        .uploads
                        .insert(upload_id.clone(), (key.clone(), BTreeMap::new()));
                    let body = format!(
                        "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
                        key, upload_id
                    )
                    .into_bytes();
                    (
                        "200 OK",
                        vec![("Content-Type", "application/xml".to_string())],
                        body,
                    )
                }
                "POST" if query_param(query, "uploadId").is_some() => {
                    let upload_id = query_param(query, "uploadId").unwrap().to_string();
                    if guard.fail_complete_calls > 0 {
                        guard.fail_complete_calls -= 1;
                        let body = b"<Error><Code>InternalError</Code><Message>injected complete error</Message></Error>".to_vec();
                        ("500 Internal Server Error", vec![], body)
                    } else {
                        let xml = String::from_utf8_lossy(&req.body);
                        let part_nums = parse_completed_part_numbers(&xml);
                        if let Some((obj_key, parts)) = guard.uploads.remove(&upload_id) {
                            let mut combined = Vec::new();
                            if part_nums.is_empty() {
                                for (_, part) in parts {
                                    combined.extend_from_slice(&part);
                                }
                            } else {
                                for pn in part_nums {
                                    if let Some(part) = parts.get(&pn) {
                                        combined.extend_from_slice(part);
                                    }
                                }
                            }
                            guard.objects.insert(obj_key.clone(), combined);
                            let body = format!(
                                "<CompleteMultipartUploadResult><Key>{}</Key><ETag>\"etag-mp\"</ETag></CompleteMultipartUploadResult>",
                                obj_key
                            )
                            .into_bytes();
                            (
                                "200 OK",
                                vec![("Content-Type", "application/xml".to_string())],
                                body,
                            )
                        } else {
                            ("404 Not Found", vec![], Vec::new())
                        }
                    }
                }
                "PUT" if query_param(query, "uploadId").is_some() => {
                    let upload_id = query_param(query, "uploadId").unwrap().to_string();
                    let part_num = query_param(query, "partNumber")
                        .and_then(|s| s.parse::<usize>().ok())
                        .unwrap_or(1);
                    if let Some((_, parts)) = guard.uploads.get_mut(&upload_id) {
                        parts.insert(part_num, req.body);
                        (
                            "200 OK",
                            vec![("ETag", format!("\"etag-part-{}\"", part_num))],
                            Vec::new(),
                        )
                    } else {
                        ("404 Not Found", vec![], Vec::new())
                    }
                }
                "PUT" => {
                    if !req.body.is_empty() && guard.fail_put_calls > 0 {
                        guard.fail_put_calls -= 1;
                        let body = b"<Error><Code>InternalError</Code><Message>injected put error</Message></Error>".to_vec();
                        ("500 Internal Server Error", vec![], body)
                    } else {
                        guard.objects.insert(key, req.body);
                        (
                            "200 OK",
                            vec![("ETag", "\"etag-put\"".to_string())],
                            Vec::new(),
                        )
                    }
                }
                "DELETE" if query_param(query, "uploadId").is_some() => {
                    let upload_id = query_param(query, "uploadId").unwrap();
                    guard.uploads.remove(upload_id);
                    ("204 No Content", vec![], Vec::new())
                }
                "DELETE" => {
                    guard.objects.remove(&key);
                    ("204 No Content", vec![], Vec::new())
                }
                _ => ("400 Bad Request", vec![], Vec::new()),
            }
        };

        // Special handling for HEAD: do not write body even if Content-Length is non-zero.
        let write_res = if req.method == "HEAD" {
            let mut buf = format!("HTTP/1.1 {}\r\n", status).into_bytes();
            for (k, v) in headers {
                if !k.eq_ignore_ascii_case("x-head-size") {
                    buf.extend_from_slice(format!("{}: {}\r\n", k, v).as_bytes());
                }
            }
            buf.extend_from_slice(b"\r\n");
            writer.write_all(&buf)
        } else {
            write_http_response(&mut writer, status, &headers, &resp_body)
        };
        if write_res.is_err() {
            return;
        }
    }
}

async fn read_all(fs: &OpendalFileSystem, path: &Path) -> Vec<u8> {
    let mut reader = fs.open(path).await.unwrap();
    let mut out = Vec::new();
    let mut buf = BytesMut::zeroed(256 * 1024);
    loop {
        let n = reader.read_full(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
    }
    reader.complete().await.unwrap();
    out
}

#[test]
fn issue_1105_flush_persists_3mb_object_to_s3_before_complete() {
    let (port, server) = TestS3Server::start();
    let fs = server.fs_for(port, "s3://my-bucket/");
    let path = Path::new("s3://my-bucket/test/repro.txt").unwrap();

    let payload: Vec<u8> = (0..3 * 1024 * 1024)
        .map(|i| ((i * 31) % 251) as u8)
        .collect();

    let rt = AsyncRuntime::single();
    rt.block_on(async {
        let mut writer = fs.create(&path, true).await.unwrap();
        for chunk in payload.chunks(128 * 1024) {
            writer.write(chunk).await.unwrap();
        }

        // `dd ... conv=fsync` and `close(2)` call `flush()` before `release`
        // calls `complete()`. The object must be visible in S3 right after `flush()`.
        writer.flush().await.unwrap();

        let status = fs.get_status(&path).await.unwrap();
        assert_eq!(
            status.len as usize,
            payload.len(),
            "S3 status size immediately after flush must match written bytes"
        );
        assert_eq!(
            server.object_bytes("my-bucket/test/repro.txt").as_deref(),
            Some(payload.as_slice()),
            "S3 object body must be persisted on flush before complete"
        );
        assert_eq!(read_all(&fs, &path).await, payload);

        // Idempotent second flush + complete must leave the object intact.
        writer.flush().await.unwrap();
        writer.complete().await.unwrap();
        assert_eq!(read_all(&fs, &path).await, payload);
    });
}

#[test]
fn writes_after_flush_preserve_committed_prefix() {
    let (port, server) = TestS3Server::start();
    let fs = server.fs_for(port, "s3://my-bucket/");
    let path = Path::new("s3://my-bucket/test/continued").unwrap();
    let rt = AsyncRuntime::single();
    rt.block_on(async {
        let mut writer = fs.create(&path, true).await.unwrap();
        writer.write(b"first").await.unwrap();
        writer.flush().await.unwrap();
        assert_eq!(read_all(&fs, &path).await, b"first");
        let requests_before_resume = server.state.lock().unwrap().requests.len();
        writer.write(b" second").await.unwrap();
        writer.flush().await.unwrap();
        assert!(
            server.state.lock().unwrap().requests[requests_before_resume..]
                .iter()
                .any(|request| request.starts_with("GET ")),
            "the first resumed write seeds the spool from the committed prefix"
        );
        assert_eq!(read_all(&fs, &path).await, b"first second");
        let requests_before_second_resume = server.state.lock().unwrap().requests.len();
        writer.write(b" third").await.unwrap();
        writer.complete().await.unwrap();
        assert!(
            server.state.lock().unwrap().requests[requests_before_second_resume..]
                .iter()
                .all(|request| !request.starts_with("GET ")),
            "subsequent resumed writes must use the local spool"
        );
        assert_eq!(read_all(&fs, &path).await, b"first second third");
    });
}

#[test]
fn failed_spool_seed_is_reported_and_sticky() {
    let (port, server) = TestS3Server::start();
    let fs = server.fs_for(port, "s3://my-bucket/");
    let path = Path::new("s3://my-bucket/test/missing-prefix").unwrap();
    let rt = AsyncRuntime::single();
    rt.block_on(async {
        let mut writer = fs.create(&path, true).await.unwrap();
        writer.write(b"first").await.unwrap();
        writer.flush().await.unwrap();
        server
            .state
            .lock()
            .unwrap()
            .objects
            .remove("my-bucket/test/missing-prefix");
        writer.write(b"second").await.unwrap();
        assert!(writer.flush().await.is_err());
        assert!(writer.complete().await.is_err());
    });
}

#[test]
fn multipart_prefix_is_preserved_after_flush() {
    let (port, server) = TestS3Server::start();
    let fs = server.fs_for(port, "s3://my-bucket/");
    let path = Path::new("s3://my-bucket/test/multipart").unwrap();
    let mut payload = vec![42; 9 * 1024 * 1024];
    let rt = AsyncRuntime::single();
    rt.block_on(async {
        let mut writer = fs.create(&path, true).await.unwrap();
        writer.write(&payload).await.unwrap();
        writer.flush().await.unwrap();
        assert_eq!(read_all(&fs, &path).await, payload);
        writer.write(b"tail").await.unwrap();
        writer.complete().await.unwrap();
        payload.extend_from_slice(b"tail");
        assert_eq!(read_all(&fs, &path).await, payload);
    });
}

#[test]
fn flush_failure_is_reported_and_remains_sticky() {
    let (port, server) = TestS3Server::start();
    let fs = server.fs_for(port, "s3://my-bucket/");
    let path = Path::new("s3://my-bucket/test/failure").unwrap();
    let rt = AsyncRuntime::single();
    rt.block_on(async {
        let mut writer = fs.create(&path, true).await.unwrap();
        writer.write(b"data").await.unwrap();
        server.state.lock().unwrap().fail_put_calls = 100;
        assert!(writer.flush().await.is_err());
        assert!(writer.complete().await.is_err());
        assert_eq!(server.object_bytes("my-bucket/test/failure"), Some(vec![]));
    });
}

#[test]
fn multipart_commit_failure_is_reported_and_sticky() {
    let (port, server) = TestS3Server::start();
    let fs = server.fs_for(port, "s3://my-bucket/");
    let path = Path::new("s3://my-bucket/test/commit-failure").unwrap();
    let payload = vec![7u8; 9 * 1024 * 1024];
    let rt = AsyncRuntime::single();
    rt.block_on(async {
        let mut writer = fs.create(&path, true).await.unwrap();
        writer.write(&payload).await.unwrap();
        server.state.lock().unwrap().fail_complete_calls = 100;
        assert!(
            writer.flush().await.is_err(),
            "a failed CompleteMultipartUpload must fail the flush"
        );
        assert!(
            writer.complete().await.is_err(),
            "the commit failure must stay sticky"
        );
        assert_eq!(
            server.object_bytes("my-bucket/test/commit-failure"),
            Some(vec![]),
            "a failed multipart commit must not publish the uploaded parts"
        );
    });
}
