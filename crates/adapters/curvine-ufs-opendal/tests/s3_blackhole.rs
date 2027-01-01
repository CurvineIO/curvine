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

//! Regression for issue #1815: a blackholed object-store path must not leave a
//! foreground UFS operation without a terminal state.
//!
//! The endpoint below accepts TCP connections and then never answers, which is
//! what the reported `iptables DROP` rule looks like to the client: the socket
//! is established, so the failure is a hang rather than a refused connection.
//! Before `opendal.operation_timeout`, every call here waited for the inner
//! `TimeoutLayer` (60 s non-IO, 150 s IO) times the number of retries.
//!
//! Run with: `cargo test -p curvine-ufs-opendal --features opendal-s3`

use curvine_error::FsError;
use curvine_fs_api::{FileSystem, Path, Reader, Writer};
use curvine_model::{FileAllocOpts, OpenFlags};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_ufs_api::OpendalConf;
use curvine_ufs_opendal::OpendalFileSystem;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The per-operation budget used by these tests.
const BUDGET: Duration = Duration::from_millis(300);

/// A ceiling for the whole assertion: far above `BUDGET`, far below the
/// smallest timeout the inner layers would produce on their own (60 s).
const PATIENCE: Duration = Duration::from_secs(5);

/// Bind a listener that accepts connections and never writes a response.
///
/// The accept loop lives on its own thread and keeps the accepted sockets open
/// for the duration of the test process, so the client stays blocked in a read.
fn stalled_endpoint() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a local stalled endpoint");
    let port = listener.local_addr().unwrap().port();

    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => held.push(stream),
                Err(_) => break,
            }
        }
    });

    port
}

/// The HTTP client honours `HTTP_PROXY`, which would send these loopback
/// requests to a proxy instead of the local endpoint, so the tests would
/// measure the proxy rather than the endpoint they scripted.
fn bypass_proxy() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        std::env::set_var("NO_PROXY", "127.0.0.1,localhost");
        std::env::set_var("no_proxy", "127.0.0.1,localhost");
    });
}

fn conf(port: u16) -> HashMap<String, String> {
    bypass_proxy();
    HashMap::from([
        (
            "s3.endpoint_url".to_string(),
            format!("http://127.0.0.1:{}", port),
        ),
        ("s3.region_name".to_string(), "us-east-1".to_string()),
        ("s3.credentials.access".to_string(), "test".to_string()),
        ("s3.credentials.secret".to_string(), "test".to_string()),
        (
            OpendalConf::OPERATION_TIMEOUT.to_string(),
            format!("{}ms", BUDGET.as_millis()),
        ),
        (
            OpendalConf::COMMIT_TIMEOUT.to_string(),
            format!("{}ms", BUDGET.as_millis()),
        ),
    ])
}

fn blackholed_fs() -> OpendalFileSystem {
    let port = stalled_endpoint();
    let path = Path::new("s3://bucket/object.bin").unwrap();
    OpendalFileSystem::new(&path, conf(port)).unwrap()
}

fn assert_bounded_timeout(start: Instant, err: FsError) {
    let elapsed = start.elapsed();
    assert!(
        matches!(err, FsError::Timeout(_)),
        "a blackholed endpoint must fail with Timeout (ETIMEDOUT), got: {}",
        err
    );
    assert!(
        elapsed >= BUDGET,
        "failed before the configured budget: {:?}",
        elapsed
    );
    assert!(
        elapsed < PATIENCE,
        "operation stayed started past the deadline: {:?}",
        elapsed
    );
}

/// The hot-read gate: `read_verify_ufs=on` issues a HEAD before serving a cached
/// block, so a hot read depends on this path.
#[test]
fn stat_on_blackholed_endpoint_times_out() {
    let fs = blackholed_fs();
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let start = Instant::now();
        let err = fs
            .get_status(&path)
            .await
            .expect_err("a blackholed stat must not succeed");
        assert_bounded_timeout(start, err);
    });
}

/// The cold-read entry point: `open` stats the object before any GET.
#[test]
fn open_on_blackholed_endpoint_times_out() {
    let fs = blackholed_fs();
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let start = Instant::now();
        let err = match fs.open(&path).await {
            Ok(_) => panic!("a blackholed open must not succeed"),
            Err(err) => err,
        };
        assert_bounded_timeout(start, err);
    });
}

/// The write path with `write_cache=off`: `create` must reach a terminal state.
#[test]
fn create_on_blackholed_endpoint_times_out() {
    let fs = blackholed_fs();
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let start = Instant::now();
        let err = fs
            .create(&path, true)
            .await
            .err()
            .expect("a blackholed create must not succeed");
        assert_bounded_timeout(start, err);
    });
}

/// A handle that never writes defers its `O_CREAT` probe to `complete()`, which
/// RELEASE calls while it holds the per-path lock. The probe must reach a
/// terminal state inside `opendal.operation_timeout` like every sibling call.
#[test]
fn deferred_create_probe_on_blackholed_endpoint_times_out() {
    let fs = blackholed_fs();
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let mut writer = fs
            .open_for_write(&path, OpenFlags::new_write_only().set_create(true))
            .await
            .expect("an open for write must not touch the endpoint");
        let start = Instant::now();
        // The outer bound turns a missing deadline into a fast failure instead
        // of a test that waits for the inner layers (60 s times the retries).
        let err = match tokio::time::timeout(PATIENCE, writer.complete()).await {
            Ok(Ok(())) => panic!("a blackholed create probe must not succeed"),
            Ok(Err(err)) => err,
            Err(_) => panic!("the deferred create probe stayed started past {PATIENCE:?}"),
        };
        assert_bounded_timeout(start, err);
    });
}

/// `create(overwrite=false)` on an existing object is rejected after exactly
/// one existence HEAD: the check is owned by the adapter, at most one metadata
/// round trip (issue #2199).
#[test]
fn create_without_overwrite_rejects_existing_object_with_one_head() {
    let (fs, log) = scripted_fs(answer_open_setup);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let err = fs
            .create(&path, false)
            .await
            .err()
            .expect("create(overwrite=false) must reject an existing object");
        assert!(
            matches!(err, FsError::FileAlreadyExists(_)),
            "create(overwrite=false) must fail with file_exists, got: {}",
            err
        );
    });
    assert_eq!(
        log.seen().iter().filter(|r| r.starts_with("HEAD")).count(),
        1,
        "the rejection must cost exactly one metadata round trip, requests: {:?}",
        log.seen()
    );
}

/// `create` on a new object costs exactly one metadata round trip (the
/// existence HEAD) plus the empty placeholder PUT.
#[test]
fn create_on_new_object_costs_one_metadata_round_trip() {
    let (fs, log) = scripted_fs(answer_create_setup);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.create(&path, false)
            .await
            .expect("create on a new object must pass its setup");
    });
    assert_eq!(
        log.seen().iter().filter(|r| r.starts_with("HEAD")).count(),
        1,
        "create must stat exactly once, requests: {:?}",
        log.seen()
    );
}

/// `create(overwrite=true)` on an existing object passes the existence HEAD
/// without the placeholder PUT.
#[test]
fn create_with_overwrite_on_existing_object_skips_the_placeholder() {
    let (fs, log) = scripted_fs(answer_open_setup);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.create(&path, true)
            .await
            .expect("create(overwrite=true) must pass on an existing object");
    });
    assert_eq!(
        log.seen().iter().filter(|r| r.starts_with("PUT")).count(),
        0,
        "no placeholder PUT on an existing object, requests: {:?}",
        log.seen()
    );
}

/// One HTTP request seen by [`scripted_endpoint`].
#[derive(Clone)]
struct Request {
    method: String,
    target: String,
    body_len: usize,
}

impl Request {
    fn describe(&self) -> String {
        format!("{} {} ({} bytes)", self.method, self.target, self.body_len)
    }
}

/// Bind an S3-like endpoint that answers requests with `script` and stalls a
/// request, holding its socket open without a response, when `script` returns
/// `None`.
///
/// The blackhole endpoint above stalls the preliminary HEAD of `open` and
/// `create`, so it cannot show that the reader and writer calls themselves are
/// bounded. This endpoint answers that setup and stalls only the request under
/// test. It returns every stalled request, so a test can prove the deadline
/// fired at the intended call rather than at an earlier one.
fn scripted_endpoint(script: fn(&Request) -> Option<&'static str>) -> (u16, Log) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a local scripted endpoint");
    let port = listener.local_addr().unwrap().port();
    let log = Log::default();

    let shared = log.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let shared = shared.clone();
            std::thread::spawn(move || serve(stream, script, shared));
        }
    });

    (port, log)
}

/// What [`scripted_endpoint`] saw: every request, and the stalled ones.
#[derive(Clone, Default)]
struct Log {
    seen: Arc<Mutex<Vec<String>>>,
    stalled: Arc<Mutex<Vec<String>>>,
}

impl Log {
    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

/// Serve keep-alive requests on one connection until a request is stalled or
/// the client closes it.
fn serve(stream: TcpStream, script: fn(&Request) -> Option<&'static str>, log: Log) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone the accepted socket"));
    let mut writer = stream;
    loop {
        let Some(req) = read_request(&mut reader) else {
            return;
        };
        log.seen.lock().unwrap().push(req.describe());
        match script(&req) {
            Some(response) => {
                if writer.write_all(response.as_bytes()).is_err() {
                    return;
                }
            }
            None => {
                log.stalled.lock().unwrap().push(req.describe());
                // Keep the socket open and silent, like a blackholed path.
                loop {
                    std::thread::sleep(Duration::from_secs(60));
                }
            }
        }
    }
}

fn read_request(reader: &mut BufReader<TcpStream>) -> Option<Request> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();

    let mut body_len = 0;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).ok()? == 0 {
            return None;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                body_len = value.trim().parse().ok()?;
            }
        }
    }

    let mut body = vec![0; body_len];
    reader.read_exact(&mut body).ok()?;
    Some(Request {
        method,
        target,
        body_len,
    })
}

const NOT_FOUND: &str = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
const PUT_OK: &str = "HTTP/1.1 200 OK\r\nETag: \"etag\"\r\nContent-Length: 0\r\n\r\n";
/// HEAD of a 16-byte object. A HEAD response carries no body.
const HEAD_16_BYTES: &str = "HTTP/1.1 200 OK\r\nContent-Length: 16\r\nETag: \"etag\"\r\n\
Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\r\n";

/// Setup for `create` on a new object: the existence HEAD finds nothing and the
/// empty placeholder PUT succeeds. Every other request stalls.
fn answer_create_setup(req: &Request) -> Option<&'static str> {
    match req.method.as_str() {
        "HEAD" => Some(NOT_FOUND),
        "PUT" if req.body_len == 0 => Some(PUT_OK),
        _ => None,
    }
}

/// Setup for `open`: the stat HEAD succeeds. Every GET stalls.
fn answer_open_setup(req: &Request) -> Option<&'static str> {
    match req.method.as_str() {
        "HEAD" => Some(HEAD_16_BYTES),
        _ => None,
    }
}

fn scripted_fs(script: fn(&Request) -> Option<&'static str>) -> (OpendalFileSystem, Log) {
    let (port, log) = scripted_endpoint(script);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    (OpendalFileSystem::new(&path, conf(port)).unwrap(), log)
}

fn assert_stalled_at(log: &Log, method: &str) {
    let stalled = log.stalled.lock().unwrap();
    assert!(
        !stalled.is_empty() && stalled.iter().all(|r| r.starts_with(method)),
        "the deadline must fire at the {} request, stalled requests: {:?}",
        method,
        stalled
    );
}

/// `read_chunk0` itself is bounded: `open` succeeds and the GET stalls.
#[test]
fn read_on_stalled_get_times_out() {
    let (fs, stalled) = scripted_fs(answer_open_setup);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let mut reader = fs.open(&path).await.expect("open must pass its HEAD");
        let mut buf = [0u8; 16];
        let start = Instant::now();
        let err = reader
            .read(&mut buf)
            .await
            .expect_err("a stalled GET must not succeed");
        assert_bounded_timeout(start, err);
    });
    assert_stalled_at(&stalled, "GET");
    let output = curvine_metrics::Metrics::text_output().unwrap();
    for sample in [
        r#"ufs_requests_total{operation="get",status="cancelled"} "#,
        r#"ufs_request_duration_seconds_count{operation="get"} "#,
    ] {
        let count = output
            .lines()
            .find_map(|line| line.strip_prefix(sample))
            .unwrap();
        assert!(count.parse::<u64>().unwrap() > 0, "{sample}");
    }
}

/// `write_chunk` itself is bounded. The first 8 MiB chunk only fills opendal's
/// multipart cache; the second starts the multipart upload, which stalls.
#[test]
fn write_on_stalled_upload_times_out_and_poisons_the_writer() {
    let (fs, stalled) = scripted_fs(answer_create_setup);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let mut writer = fs
            .create(&path, true)
            .await
            .expect("create must pass its setup");
        let data = vec![7u8; 8 * 1024 * 1024 + 1];
        writer
            .write(&data)
            .await
            .expect("the first chunk is only cached");
        let start = Instant::now();
        let err = writer
            .write(&data)
            .await
            .expect_err("a stalled upload must not succeed");
        assert_bounded_timeout(start, err);

        // The timed-out chunk is gone from the buffer, so committing now would
        // publish an object with a hole in it. The writer must refuse at once
        // with the original cause instead of trying another upload.
        let err = writer
            .complete()
            .await
            .expect_err("complete after a failed upload must not report success");
        assert!(
            err.to_string().contains("already failed"),
            "complete must report the earlier upload failure: {}",
            err
        );
        assert!(
            matches!(err, FsError::Timeout(_)),
            "a timed-out writer must keep failing with Timeout (ETIMEDOUT), got: {}",
            err
        );
    });
    assert_stalled_at(&stalled, "POST");
}

/// `complete` itself is bounded, and a retried `complete` after the timeout
/// must not report an upload that was never committed as successful.
#[test]
fn complete_on_stalled_close_times_out_and_stays_failed() {
    let (fs, stalled) = scripted_fs(answer_create_setup);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let mut writer = fs
            .create(&path, true)
            .await
            .expect("create must pass its setup");
        writer
            .write(b"payload")
            .await
            .expect("a small write is buffered");

        let start = Instant::now();
        let err = writer
            .complete()
            .await
            .expect_err("a stalled close must not succeed");
        assert_bounded_timeout(start, err);

        let err = writer
            .complete()
            .await
            .expect_err("a retried complete must not commit an empty object");
        assert!(
            err.to_string().contains("already failed")
                && err.to_string().contains("exceeded opendal.commit_timeout"),
            "the retry must report the original cause: {}",
            err
        );
        assert!(
            matches!(err, FsError::Timeout(_)),
            "a timed-out writer must keep failing with Timeout (ETIMEDOUT), got: {}",
            err
        );
    });
    assert_stalled_at(&stalled, "PUT");
}

const NO_CONTENT: &str = "HTTP/1.1 204 No Content\r\n\r\n";
const FORBIDDEN: &str = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";

fn initiate_multipart_ok() -> &'static str {
    static RESPONSE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    RESPONSE.get_or_init(|| {
        let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>object.bin</Key>\
<UploadId>upload-1</UploadId></InitiateMultipartUploadResult>";
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        )
    })
}

/// A multipart upload that starts, then has `part` answer every UploadPart.
/// The abort (`DELETE ?uploadId=`) succeeds and every other request stalls.
fn answer_multipart(req: &Request, part: &'static str) -> Option<&'static str> {
    match req.method.as_str() {
        "HEAD" => Some(NOT_FOUND),
        "PUT" if req.body_len == 0 => Some(PUT_OK),
        "POST" if req.target.contains("uploads") => Some(initiate_multipart_ok()),
        "PUT" if req.target.contains("partNumber=") => Some(part),
        "DELETE" if req.target.contains("uploadId=upload-1") => Some(NO_CONTENT),
        _ => None,
    }
}

fn answer_multipart_part_forbidden(req: &Request) -> Option<&'static str> {
    answer_multipart(req, FORBIDDEN)
}

fn answer_multipart_part_ok(req: &Request) -> Option<&'static str> {
    answer_multipart(req, PUT_OK)
}

fn assert_aborted(log: &Log) {
    let seen = log.seen();
    assert!(
        seen.iter()
            .any(|r| r.starts_with("DELETE") && r.contains("uploadId=upload-1")),
        "the multipart upload must be aborted, requests: {:?}",
        seen
    );
}

/// A failed part upload aborts the multipart upload instead of leaving its
/// parts in the object store.
#[test]
fn failed_part_upload_aborts_the_multipart_upload() {
    let (fs, log) = scripted_fs(answer_multipart_part_forbidden);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let mut writer = fs
            .create(&path, true)
            .await
            .expect("create must pass its setup");
        let data = vec![7u8; 8 * 1024 * 1024 + 1];
        writer
            .write(&data)
            .await
            .expect("the first chunk is only cached");
        let err = writer
            .write(&data)
            .await
            .expect_err("a rejected part upload must not succeed");
        assert!(
            !matches!(err, FsError::Timeout(_)),
            "a rejected part is not a timeout: {}",
            err
        );
        let err = writer
            .complete()
            .await
            .expect_err("complete after a failed upload must not report success");
        assert!(
            !matches!(err, FsError::Timeout(_)),
            "the retried call keeps the original kind: {}",
            err
        );
    });
    assert_aborted(&log);
}

/// `cancel` aborts a multipart upload that has already uploaded parts.
#[test]
fn cancel_aborts_the_multipart_upload() {
    let (fs, log) = scripted_fs(answer_multipart_part_ok);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let mut writer = fs
            .create(&path, true)
            .await
            .expect("create must pass its setup");
        let data = vec![7u8; 8 * 1024 * 1024 + 1];
        writer
            .write(&data)
            .await
            .expect("the first chunk is cached");
        writer
            .write(&data)
            .await
            .expect("the second chunk uploads part 1");
        writer.cancel().await.expect("cancel never fails");
    });
    assert_aborted(&log);
}

/// Setup for a file rename on S3: the source stat HEAD succeeds. S3 has no
/// native rename, so the fallback copy (a PUT with `x-amz-copy-source`) stalls.
fn answer_rename_setup(req: &Request) -> Option<&'static str> {
    match req.method.as_str() {
        "HEAD" => Some(HEAD_16_BYTES),
        _ => None,
    }
}

/// The rename fallback copies the whole object on the server, so the copy is
/// bounded by `opendal.commit_timeout` rather than `opendal.operation_timeout`.
#[test]
fn rename_copy_is_bounded_by_commit_timeout() {
    let (fs, stalled) = scripted_fs(answer_rename_setup);
    let src = Path::new("s3://bucket/object.bin").unwrap();
    let dst = Path::new("s3://bucket/renamed.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let start = Instant::now();
        let err = fs
            .rename(&src, &dst)
            .await
            .expect_err("a stalled copy must not succeed");
        assert!(
            err.to_string().contains("exceeded opendal.commit_timeout"),
            "the copy must be bounded by commit_timeout: {}",
            err
        );
        assert_bounded_timeout(start, err);
    });
    assert_stalled_at(&stalled, "PUT");
}

#[test]
fn failed_resize_on_existing_s3_object_returns_unsupported_without_writing() {
    let (fs, log) = scripted_fs(answer_open_setup);
    let path = Path::new("s3://bucket/object.bin").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let mut writer = fs
            .create(&path, true)
            .await
            .expect("create(overwrite=true) must pass on an existing S3 object");
        writer
            .write(b"pending S3 bytes")
            .await
            .expect("small S3 write stays buffered locally");

        let err = writer
            .resize(FileAllocOpts::with_truncate(100))
            .await
            .expect_err("S3 writer resize must be rejected as unsupported");
        assert!(
            matches!(err, FsError::Unsupported(_)),
            "expected Unsupported (ENOSYS) instead of Common/EIO, got: {:?}",
            err
        );

        writer.cancel().await.expect("cancel after failed resize");
    });

    let seen = log.seen();
    assert!(
        !seen
            .iter()
            .any(|r| r.starts_with("PUT") || r.starts_with("POST")),
        "failed resize + cancel must not overwrite existing S3 object, requests: {:?}",
        seen
    );
    let stalled = log.stalled.lock().unwrap();
    assert!(
        stalled.is_empty(),
        "no request should have stalled: {:?}",
        *stalled
    );
}

fn list_one_directory_child() -> &'static str {
    static RESPONSE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    RESPONSE.get_or_init(|| {
        let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
<Name>bucket</Name><Prefix>model.pt/</Prefix><KeyCount>1</KeyCount><MaxKeys>1</MaxKeys>\
<IsTruncated>false</IsTruncated><Contents><Key>model.pt/child</Key>\
<LastModified>2026-10-01T00:00:00.000Z</LastModified>\
<ETag>test-etag</ETag><Size>1</Size></Contents></ListBucketResult>";
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        )
    })
}

/// A directory: OpenDAL resolves its stat with LIST.
fn answer_directory_stat(req: &Request) -> Option<&'static str> {
    match req.method.as_str() {
        "GET" if req.target.contains("prefix=") => Some(list_one_directory_child()),
        _ => Some(NOT_FOUND),
    }
}

/// A directory that also carries a `dir/` marker object; stat must ignore it.
fn answer_directory_with_marker(req: &Request) -> Option<&'static str> {
    match req.method.as_str() {
        "GET" if req.target.contains("prefix=") => Some(list_one_directory_child()),
        "GET" if req.target.contains("model.pt/") => {
            Some("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"etag\"\r\n\r\n")
        }
        _ => Some(NOT_FOUND),
    }
}

fn answer_object_stat(req: &Request) -> Option<&'static str> {
    match req.method.as_str() {
        "HEAD" => Some(HEAD_16_BYTES),
        _ => Some(NOT_FOUND),
    }
}

#[test]
fn dir_status_hint_probes_the_directory_shape_only() {
    let (fs, log) = scripted_fs(answer_directory_stat);
    let path = Path::new("s3://bucket/model.pt").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.get_status_hinted(&path, true)
            .await
            .expect("a hinted directory stat must resolve");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        1,
        "hinted dir stat must cost one listing request, requests: {:?}",
        seen
    );
    assert!(
        seen[0].starts_with("GET") && seen[0].contains("prefix=model.pt%2F"),
        "hinted dir stat must probe the directory prefix first, requests: {:?}",
        seen
    );
}

#[test]
fn dir_status_hint_does_not_read_a_dir_marker() {
    let (fs, log) = scripted_fs(answer_directory_with_marker);
    let path = Path::new("s3://bucket/model.pt").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.get_status_hinted(&path, true)
            .await
            .expect("a hinted directory stat must resolve");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        1,
        "a marker object must not add a probe, requests: {:?}",
        seen
    );
    assert!(
        seen[0].contains("prefix=model.pt%2F"),
        "hinted dir stat must go straight to LIST, requests: {:?}",
        seen
    );
}

#[test]
fn unhinted_status_probes_the_object_before_the_directory() {
    let (fs, log) = scripted_fs(answer_directory_stat);
    let path = Path::new("s3://bucket/model.pt").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.get_status(&path)
            .await
            .expect("an unhinted stat must still resolve");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        2,
        "an unhinted stat keeps both probes, requests: {:?}",
        seen
    );
    assert!(
        seen[0].starts_with("HEAD")
            && seen[1].starts_with("GET")
            && seen[1].contains("prefix=model.pt%2F"),
        "without a hint the file shape is probed before the directory, requests: {:?}",
        seen
    );
}

#[test]
fn unhinted_status_for_extensionless_object_costs_one_head() {
    let (fs, log) = scripted_fs(answer_object_stat);
    let path = Path::new("s3://bucket/README").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.get_status(&path)
            .await
            .expect("an unhinted file stat must resolve");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        1,
        "an unhinted file stat must cost one HEAD, requests: {:?}",
        seen
    );
    assert!(
        seen[0].starts_with("HEAD"),
        "an unhinted file stat must probe the object first, requests: {:?}",
        seen
    );
}

#[test]
fn unhinted_status_for_directory_falls_back_to_list() {
    let (fs, log) = scripted_fs(answer_directory_stat);
    let path = Path::new("s3://bucket/model.pt").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.get_status(&path)
            .await
            .expect("an unhinted directory stat must resolve");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        2,
        "an unhinted dir stat probes HEAD, then LIST, requests: {:?}",
        seen
    );
    assert!(
        seen[0].starts_with("HEAD")
            && seen[1].starts_with("GET")
            && seen[1].contains("prefix=model.pt%2F"),
        "an unhinted dir must probe HEAD, then LIST, requests: {:?}",
        seen
    );
}

#[test]
fn file_status_hint_probes_the_object_shape_only() {
    let (fs, log) = scripted_fs(answer_object_stat);
    let path = Path::new("s3://bucket/README").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.get_status_hinted(&path, false)
            .await
            .expect("a hinted file stat must resolve");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        1,
        "hinted file stat must cost one HEAD, requests: {:?}",
        seen
    );
    assert!(
        seen[0].starts_with("HEAD"),
        "hinted file stat must probe the object first, requests: {:?}",
        seen
    );
}

#[test]
fn file_status_hint_falls_back_to_the_directory() {
    let (fs, log) = scripted_fs(answer_directory_stat);
    let path = Path::new("s3://bucket/model.pt").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let status = fs
            .get_status_hinted(&path, false)
            .await
            .expect("a file hint on a directory must still resolve");
        assert!(status.is_dir, "the directory must resolve as a directory");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        2,
        "a file hint on a directory probes HEAD then LIST, requests: {:?}",
        seen
    );
    assert!(
        seen[0].starts_with("HEAD")
            && seen[1].starts_with("GET")
            && seen[1].contains("prefix=model.pt%2F"),
        "a file hint on a directory must probe the object, then LIST, requests: {:?}",
        seen
    );
}

#[test]
fn status_for_root_costs_no_request_and_is_dir() {
    let (fs, log) = scripted_fs(answer_object_stat);
    let path = Path::new("s3://bucket").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        let status = fs
            .get_status(&path)
            .await
            .expect("root status must resolve");
        assert!(status.is_dir, "root must be a directory");
    });
    let seen = log.seen();
    assert!(
        seen.is_empty(),
        "root status must not send any request, requests: {:?}",
        seen
    );
}

#[test]
fn dir_status_hint_falls_back_to_the_object_shape() {
    let (fs, log) = scripted_fs(answer_object_stat);
    let path = Path::new("s3://bucket/model.pt").unwrap();
    let rt = AsyncRuntime::single();

    rt.block_on(async move {
        fs.get_status_hinted(&path, true)
            .await
            .expect("a wrong hint must still find the object");
    });
    let seen = log.seen();
    assert_eq!(
        seen.len(),
        2,
        "a hint miss probes LIST, then the object, requests: {:?}",
        seen
    );
    assert!(
        seen[0].starts_with("GET")
            && seen[0].contains("prefix=model.pt%2F")
            && seen[1].starts_with("HEAD"),
        "a dir hint miss must probe the directory shape first, requests: {:?}",
        seen
    );
}
