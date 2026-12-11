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

//! `ufs.data_endpoint.*`: object reads are served by the data endpoint, and nothing else is.
//!
//! Two loopback HTTP servers stand in for the object store and the CDN. Both answer every request
//! (so a misplaced request still succeeds and has to be caught by the request log), and the CDN
//! refuses a read that is not signed. Like a real object store they answer a ranged `GET` with
//! `206` and the requested slice, and every object byte depends on its offset, so bytes served
//! from the wrong offset cannot pass for the right ones.
//!
//! Run with: `cargo test -p curvine-ufs-opendal --features opendal-s3 --test data_endpoint`

use curvine_fs_api::{FileSystem, Path, Reader, Writer};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_ufs_api::OpendalConf;
use curvine_ufs_opendal::OpendalFileSystem;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Object size the origin reports and the data plane serves: four read chunks and a short tail
/// in the tests that set [`CHUNK`].
const OBJECT_LEN: usize = 4 * CHUNK + 17;

/// `opendal.read_chunk_size` of the tests that read an object in more than one ranged `GET`.
const CHUNK: usize = 1024;

/// CloudFront key pair ID the data endpoint is configured with. Not a real key pair.
const KEY_PAIR_ID: &str = "K1EXAMPLEEXAMPLE";

/// An empty `ListBucketResult`, so a listing succeeds wherever it is served.
const EMPTY_LISTING: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
<Name>bucket</Name><Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys>\
<IsTruncated>false</IsTruncated></ListBucketResult>";

/// A throwaway 2048-bit key for this test: no key material is stored in the repository.
fn test_key() -> String {
    static KEY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let key =
            rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).expect("generate a test key");
        rsa::pkcs1::EncodeRsaPrivateKey::to_pkcs1_pem(&key, rsa::pkcs1::LineEnding::LF)
            .expect("encode a test key")
            .to_string()
    });
    KEY.clone()
}

/// The object as one server holds it: every byte depends on its offset and on the server.
fn object(server: u8) -> Vec<u8> {
    (0..OBJECT_LEN)
        .map(|offset| (offset % 251) as u8 ^ server)
        .collect()
}

fn origin_object() -> Vec<u8> {
    object(0x00)
}

fn cdn_object() -> Vec<u8> {
    object(0x55)
}

fn proxy_object() -> Vec<u8> {
    object(0xaa)
}

/// One request as the fake server saw it, headers included.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn has_amz_header(&self) -> bool {
        self.headers
            .iter()
            .any(|(key, _)| key.to_ascii_lowercase().starts_with("x-amz-"))
    }

    /// The inclusive byte range of a `Range: bytes=<start>-<end>` request.
    fn range(&self) -> Option<(usize, usize)> {
        let (start, end) = self
            .header("range")?
            .strip_prefix("bytes=")?
            .split_once('-')?;
        Some((start.parse().ok()?, end.parse().ok()?))
    }
}

/// What a fake server answers: a status and the whole object or document.
struct Reply {
    status: u16,
    body: Vec<u8>,
    /// Answer a ranged `GET` with `200` and the whole body, as an endpoint without range support.
    ignore_range: bool,
    /// Announce the body, send half of it and close the connection.
    cut_body: bool,
}

impl Reply {
    fn ok(body: Vec<u8>) -> Self {
        Self {
            status: 200,
            body,
            ignore_range: false,
            cut_body: false,
        }
    }

    fn status(status: u16) -> Self {
        Self {
            status,
            ..Self::ok(Vec::new())
        }
    }
}

type Handler = fn(&Seen) -> Reply;

/// A loopback HTTP/1.1 server answering with whatever `handler` returns.
#[derive(Clone)]
struct Server {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Server {
    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn requests(&self, method: &str) -> Vec<Seen> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| seen.method == method)
            .cloned()
            .collect()
    }

    fn all(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// The `Range` of every `GET`, in offset order (chunks are fetched concurrently).
    fn ranges(&self) -> Vec<String> {
        let mut reads = self.requests("GET");
        reads.sort_by_key(|seen| seen.range());
        reads
            .iter()
            .map(|seen| seen.header("range").unwrap_or("<none>").to_string())
            .collect()
    }
}

fn serve(handler: Handler) -> Server {
    // The HTTP client honours `HTTP_PROXY`, which would send loopback requests elsewhere.
    std::env::set_var("NO_PROXY", "127.0.0.1,localhost");
    std::env::set_var("no_proxy", "127.0.0.1,localhost");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback endpoint");
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));

    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let log = log.clone();
            std::thread::spawn(move || handle(stream, handler, log));
        }
    });

    Server { port, seen }
}

/// A loopback address nothing listens on.
fn closed_endpoint() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback endpoint");
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    format!("http://127.0.0.1:{port}")
}

fn handle(stream: TcpStream, handler: Handler, log: Arc<Mutex<Vec<Seen>>>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone the socket"));
    let mut writer = stream;
    loop {
        let Some(request) = read_request(&mut reader) else {
            return;
        };
        log.lock().unwrap().push(request.clone());

        let reply = handler(&request);
        let total = reply.body.len();
        // Like an object store: a ranged `GET` of an existing object is a `206` with the slice.
        let slice = match request.range() {
            Some((start, end))
                if request.method == "GET" && reply.status == 200 && !reply.ignore_range =>
            {
                Some((start, end.min(total.saturating_sub(1))))
            }
            _ => None,
        };
        let (status, body, content_range) = match slice {
            Some((start, end)) => (
                206,
                &reply.body[start..=end],
                format!("Content-Range: bytes {start}-{end}/{total}\r\n"),
            ),
            None => (reply.status, &reply.body[..], String::new()),
        };

        let reason = if status < 300 { "OK" } else { "Error" };
        // A HEAD gets the headers of the GET it stands for, with no body.
        let head = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\n{content_range}ETag: \"etag\"\r\n\
             Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\r\n",
            body.len()
        );
        let mut response = head.into_bytes();
        if request.method != "HEAD" {
            let sent = if reply.cut_body {
                body.len() / 2
            } else {
                body.len()
            };
            response.extend_from_slice(&body[..sent]);
        }
        if writer.write_all(&response).is_err() {
            return;
        }
        if reply.cut_body {
            let _ = writer.shutdown(Shutdown::Both);
            return;
        }
    }
}

fn read_request(reader: &mut BufReader<TcpStream>) -> Option<Seen> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();

    let mut headers = Vec::new();
    let mut body_len = 0usize;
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
            let value = value.trim().to_string();
            if name.eq_ignore_ascii_case("content-length") {
                body_len = value.parse().unwrap_or(0);
            }
            headers.push((name.trim().to_string(), value));
        }
    }

    // Drain a request body so the next request on this connection starts clean.
    if body_len > 0 {
        let mut sink = vec![0u8; body_len];
        reader.read_exact(&mut sink).ok()?;
    }
    Some(Seen {
        method,
        target,
        headers,
    })
}

/// A normal object store: metadata, listings and object bodies.
fn origin(req: &Seen) -> Reply {
    match req.method.as_str() {
        "HEAD" => Reply::ok(origin_object()),
        "GET" if req.target.contains("list-type=2") => Reply::ok(EMPTY_LISTING.as_bytes().to_vec()),
        "GET" => Reply::ok(origin_object()),
        _ => Reply::status(500),
    }
}

fn is_signed(req: &Seen) -> bool {
    req.method == "GET" && req.target.contains("Signature=") && req.target.contains("Key-Pair-Id=")
}

/// A private data plane: a read without a CloudFront signature is refused.
fn signed_cdn(req: &Seen) -> Reply {
    if is_signed(req) {
        Reply::ok(cdn_object())
    } else {
        Reply::status(403)
    }
}

/// A data plane without range support: every read is answered with the whole object.
fn cdn_ignoring_range(req: &Seen) -> Reply {
    Reply {
        ignore_range: true,
        ..signed_cdn(req)
    }
}

/// A data plane that drops the connection in the middle of a body.
fn cdn_cutting_bodies(req: &Seen) -> Reply {
    Reply {
        cut_body: true,
        ..signed_cdn(req)
    }
}

/// A data plane that refuses every read, signed or not.
fn cdn_refusing_reads(_req: &Seen) -> Reply {
    Reply::status(403)
}

/// An object store whose object exists and is empty.
fn origin_with_an_empty_object(req: &Seen) -> Reply {
    match req.method.as_str() {
        "HEAD" => Reply::ok(Vec::new()),
        _ => Reply::status(500),
    }
}

/// A caching proxy in front of the origin: same path layout, forwards the origin request.
fn plain_proxy(req: &Seen) -> Reply {
    match req.method.as_str() {
        "HEAD" | "GET" => Reply::ok(proxy_object()),
        _ => Reply::status(403),
    }
}

fn base_conf(origin_url: &str, data_endpoint: &str) -> HashMap<String, String> {
    HashMap::from([
        ("s3.endpoint_url".to_string(), origin_url.to_string()),
        ("s3.region_name".to_string(), "us-east-1".to_string()),
        ("s3.credentials.access".to_string(), "test".to_string()),
        ("s3.credentials.secret".to_string(), "test".to_string()),
        (OpendalConf::RETRY_TIMES.to_string(), "0".to_string()),
        (
            OpendalConf::OPERATION_TIMEOUT.to_string(),
            format!("{}ms", Duration::from_secs(10).as_millis()),
        ),
        ("ufs.data_endpoint".to_string(), data_endpoint.to_string()),
    ])
}

fn conf(
    origin: &Server,
    data_endpoint: &Server,
    extra: &[(&str, &str)],
) -> HashMap<String, String> {
    let mut conf = base_conf(&origin.url(), &data_endpoint.url());
    for (key, value) in extra {
        conf.insert(key.to_string(), value.to_string());
    }
    conf
}

/// An `object` mode, CloudFront-signed data endpoint at `cdn_url`.
fn cloudfront_conf_at(origin_url: &str, cdn_url: &str) -> HashMap<String, String> {
    let mut conf = base_conf(origin_url, cdn_url);
    conf.insert("ufs.data_endpoint.mode".to_string(), "object".to_string());
    conf.insert(
        "ufs.data_endpoint.sign".to_string(),
        "cloudfront".to_string(),
    );
    conf.insert(
        "ufs.data_endpoint.cloudfront.key_pair_id".to_string(),
        KEY_PAIR_ID.to_string(),
    );
    conf.insert(
        "ufs.data_endpoint.cloudfront.private_key".to_string(),
        test_key(),
    );
    conf
}

fn cloudfront_conf(origin: &Server, cdn: &Server) -> HashMap<String, String> {
    cloudfront_conf_at(&origin.url(), &cdn.url())
}

/// The same mount reading `CHUNK` bytes per ranged `GET`.
fn chunked_cloudfront_conf(origin: &Server, cdn: &Server) -> HashMap<String, String> {
    let mut conf = cloudfront_conf(origin, cdn);
    conf.insert(OpendalConf::READ_CHUNK_SIZE.to_string(), CHUNK.to_string());
    conf
}

fn object_path() -> Path {
    Path::new("s3://bucket/datasets/a.glb").unwrap()
}

fn read_once(fs: &OpendalFileSystem, path: &Path, rt: &AsyncRuntime, len: usize) -> Vec<u8> {
    rt.block_on(async {
        let mut reader = fs.open(path).await.expect("open");
        let mut buf = vec![0u8; len];
        let n = reader.read(&mut buf).await.expect("read");
        buf.truncate(n);
        buf
    })
}

/// The text of the error a first read of the object fails with.
fn read_error(fs: &OpendalFileSystem, rt: &AsyncRuntime) -> String {
    rt.block_on(async {
        let mut reader = fs.open(&object_path()).await.expect("open");
        let mut buf = vec![0u8; OBJECT_LEN];
        reader
            .read_full(&mut buf)
            .await
            .expect_err("the read must fail")
            .to_string()
    })
}

/// A data-plane error names the endpoint, never the signed query that authenticated the request.
fn assert_names_the_endpoint_without_its_query(message: &str, endpoint: &str) {
    assert!(
        message.contains(&format!("{endpoint}/datasets/a.glb")),
        "the error must name the data-plane URL: {message}"
    );
    for secret in ["Signature=", "Key-Pair-Id", "Expires="] {
        assert!(
            !message.contains(secret),
            "the signed query must not be echoed: {message}"
        );
    }
}

#[test]
fn reads_are_served_by_a_signed_cloudfront_data_endpoint() {
    let origin = serve(origin);
    let cdn = serve(signed_cdn);
    let path = object_path();
    let fs = OpendalFileSystem::new(&path, cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    let data = read_once(&fs, &path, &rt, 64);

    assert_eq!(
        data,
        cdn_object()[..64],
        "the body must come from the data endpoint"
    );
    assert!(
        origin.requests("GET").is_empty(),
        "no read may reach the primary endpoint: {:?}",
        origin.requests("GET")
    );

    let reads = cdn.requests("GET");
    assert_eq!(reads.len(), 1, "one read, got: {reads:?}");
    let read = &reads[0];
    // The object fits in one chunk, and the read is still a ranged `GET` for all of it: the data
    // plane has to answer 206 here too.
    assert_eq!(read.header("range"), Some("bytes=0-4112"));
    // `object` mode addresses the key at the root of the data endpoint: no `/bucket` segment.
    assert!(
        read.target.starts_with("/datasets/a.glb?"),
        "unexpected data-plane path: {}",
        read.target
    );
    assert!(read.target.contains("Expires="), "not a signed URL");
    assert!(read.target.contains(&format!("Key-Pair-Id={KEY_PAIR_ID}")));
    assert!(
        read.header("authorization").is_none(),
        "the origin signature must not follow the read: {:?}",
        read.headers
    );
    assert!(
        !read.has_amz_header(),
        "no `x-amz-*` header may follow the read: {:?}",
        read.headers
    );
}

#[test]
fn a_read_larger_than_one_chunk_is_one_ranged_get_per_chunk() {
    let origin = serve(origin);
    let cdn = serve(signed_cdn);
    let path = object_path();
    let fs = OpendalFileSystem::new(&path, chunked_cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    let data = rt.block_on(async {
        let mut reader = fs.open(&path).await.expect("open");
        let mut buf = vec![0u8; OBJECT_LEN];
        let n = reader.read_full(&mut buf).await.expect("read");
        assert_eq!(n, OBJECT_LEN);
        buf
    });

    assert!(
        data == cdn_object(),
        "every chunk must land at its own offset"
    );
    assert_eq!(
        cdn.ranges(),
        [
            "bytes=0-1023",
            "bytes=1024-2047",
            "bytes=2048-3071",
            "bytes=3072-4095",
            "bytes=4096-4112",
        ]
    );
    assert!(
        cdn.requests("GET").iter().all(is_signed),
        "every chunk must be signed: {:?}",
        cdn.requests("GET")
    );
    assert!(origin.requests("GET").is_empty(), "{:?}", origin.all());
}

#[test]
fn a_positioned_read_asks_the_data_plane_for_its_own_range() {
    let origin = serve(origin);
    let cdn = serve(signed_cdn);
    let path = object_path();
    let fs = OpendalFileSystem::new(&path, chunked_cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    let data = rt.block_on(async {
        let mut reader = fs.open(&path).await.expect("open");
        reader.seek(2500).await.expect("seek");
        let mut buf = vec![0u8; 100];
        let n = reader.read(&mut buf).await.expect("read");
        buf.truncate(n);
        buf
    });

    assert_eq!(data, cdn_object()[2500..2600]);
    assert_eq!(cdn.ranges(), ["bytes=2500-3523"]);
}

#[test]
fn an_empty_object_is_read_without_asking_the_data_plane() {
    let origin = serve(origin_with_an_empty_object);
    let cdn = serve(signed_cdn);
    let path = object_path();
    let fs = OpendalFileSystem::new(&path, cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    // The length comes from the origin `HEAD`; with nothing to read no `GET` is issued, so there
    // is no `Range` for the data plane to answer (an object store answers one on an empty object
    // with 416).
    let data = read_once(&fs, &path, &rt, 64);

    assert!(data.is_empty());
    assert!(cdn.all().is_empty(), "{:?}", cdn.all());
    assert!(origin.requests("GET").is_empty(), "{:?}", origin.all());
}

#[test]
fn a_data_endpoint_that_ignores_range_fails_the_read() {
    let origin = serve(origin);
    let cdn = serve(cdn_ignoring_range);
    let path = object_path();
    let fs = OpendalFileSystem::new(&path, chunked_cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    // Read one chunk, drop the stream and read on: the second stream starts at offset 1024. An
    // endpoint that answers `Range: bytes=1024-2047` with the whole object would otherwise hand
    // back bytes 0.. as if they were bytes 1024.. — no error, wrong data.
    let outcome = rt.block_on(async {
        let mut reader = fs.open(&path).await.expect("open");
        let mut buf = vec![0u8; CHUNK];
        reader.read_full(&mut buf).await?;
        reader.complete().await?;
        reader.read_full(&mut buf).await?;
        Ok::<_, curvine_error::FsError>(buf)
    });

    let message = match outcome {
        Err(err) => err.to_string(),
        Ok(bytes) => panic!(
            "a read at offset {CHUNK} returned {} bytes that are {} the object bytes at offset 0",
            bytes.len(),
            if bytes == cdn_object()[..CHUNK] {
                "exactly"
            } else {
                "not even"
            }
        ),
    };
    assert!(message.contains("Range"), "got: {message}");
    assert_names_the_endpoint_without_its_query(&message, &cdn.url());
}

#[test]
fn object_keys_are_found_behind_an_origin_endpoint_with_a_base_path() {
    let origin = serve(origin);
    let cdn = serve(signed_cdn);
    let path = object_path();
    // The S3 backend puts the bucket after the endpoint's own path: `/gateway/bucket/<key>`.
    let conf = cloudfront_conf_at(&format!("{}/gateway", origin.url()), &cdn.url());
    let fs = OpendalFileSystem::new(&path, conf).expect("mount");
    let rt = AsyncRuntime::single();

    let data = read_once(&fs, &path, &rt, 64);

    assert_eq!(data, cdn_object()[..64]);
    let stats = origin.requests("HEAD");
    assert!(
        stats
            .iter()
            .any(|seen| seen.target == "/gateway/bucket/datasets/a.glb"),
        "the origin layout this test is about: {stats:?}"
    );
    let reads = cdn.requests("GET");
    assert_eq!(reads.len(), 1, "one read, got: {reads:?}");
    assert!(
        reads[0].target.starts_with("/datasets/a.glb?"),
        "neither the base path nor the bucket belongs to the key: {}",
        reads[0].target
    );
}

#[test]
fn a_refused_read_names_the_data_endpoint_without_the_signed_query() {
    let origin = serve(origin);
    let cdn = serve(cdn_refusing_reads);
    let fs = OpendalFileSystem::new(&object_path(), cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    let message = read_error(&fs, &rt);

    assert!(message.contains("403"), "got: {message}");
    assert_names_the_endpoint_without_its_query(&message, &cdn.url());
}

#[test]
fn an_unreachable_data_endpoint_is_named_without_the_signed_query() {
    let origin = serve(origin);
    let cdn_url = closed_endpoint();
    let conf = cloudfront_conf_at(&origin.url(), &cdn_url);
    let fs = OpendalFileSystem::new(&object_path(), conf).expect("mount");
    let rt = AsyncRuntime::single();

    let message = read_error(&fs, &rt);

    assert_names_the_endpoint_without_its_query(&message, &cdn_url);
    assert!(
        origin.requests("GET").is_empty(),
        "there is no fallback to the primary endpoint: {:?}",
        origin.requests("GET")
    );
}

#[test]
fn a_body_cut_short_is_reported_without_the_signed_query() {
    let origin = serve(origin);
    let cdn = serve(cdn_cutting_bodies);
    let fs = OpendalFileSystem::new(&object_path(), cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    let message = read_error(&fs, &rt);

    assert_names_the_endpoint_without_its_query(&message, &cdn.url());
}

#[test]
fn reads_keep_the_origin_request_behind_a_caching_proxy() {
    let origin = serve(origin);
    let proxy = serve(plain_proxy);
    let path = object_path();
    // No `mode`: the default keeps the request the mount would have sent to S3.
    let fs = OpendalFileSystem::new(&path, conf(&origin, &proxy, &[])).expect("mount");
    let rt = AsyncRuntime::single();

    let data = read_once(&fs, &path, &rt, 64);

    assert_eq!(data, proxy_object()[..64]);
    assert!(origin.requests("GET").is_empty(), "{:?}", origin.all());

    let reads = proxy.requests("GET");
    assert_eq!(reads.len(), 1, "one read, got: {reads:?}");
    assert_eq!(reads[0].target, "/bucket/datasets/a.glb");
    // A proxy forwards the request to the origin, so the SigV4 signature must be intact.
    assert!(
        reads[0].header("authorization").is_some(),
        "proxy mode must keep the origin signature: {:?}",
        reads[0].headers
    );
}

#[test]
fn listings_and_append_stay_on_the_primary_endpoint() {
    let origin = serve(origin);
    let cdn = serve(signed_cdn);
    let path = object_path();
    let fs = OpendalFileSystem::new(&path, cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    // A listing is a `GET` with a query: it belongs to the control plane.
    rt.block_on(async {
        let dir = Path::new("s3://bucket/datasets/").unwrap();
        fs.list_status(&dir).await.expect("list_status");
    });

    // `append` reads the current body and writes it back, so its read must not come from a cache.
    rt.block_on(async {
        let writer = fs.append(&path).await.expect("append");
        // `append` seeds the writer with the current body, so its position is the object length.
        assert_eq!(writer.pos(), OBJECT_LEN as i64);
    });

    assert!(
        cdn.requests("GET").is_empty(),
        "listings and append must not touch the data plane: {:?}",
        cdn.all()
    );
    let origin_reads = origin.requests("GET");
    assert!(
        origin_reads
            .iter()
            .any(|seen| seen.target.contains("list-type=2")),
        "the listing must go to the primary endpoint: {origin_reads:?}"
    );
    assert!(
        origin_reads
            .iter()
            .any(|seen| seen.target.starts_with("/bucket/datasets/a.glb")),
        "append must read the current body from the primary endpoint: {origin_reads:?}"
    );
}

#[test]
fn without_a_data_endpoint_reads_stay_on_the_primary_endpoint() {
    let origin = serve(origin);
    let unused = serve(signed_cdn);
    let path = object_path();
    let mut conf = conf(&origin, &unused, &[]);
    conf.remove("ufs.data_endpoint");

    let fs = OpendalFileSystem::new(&path, conf).expect("mount");
    let rt = AsyncRuntime::single();
    let data = read_once(&fs, &path, &rt, 64);

    assert_eq!(data, origin_object()[..64]);
    assert!(
        unused.all().is_empty(),
        "an unconfigured data endpoint must not be contacted: {:?}",
        unused.all()
    );
}

#[test]
fn an_invalid_data_endpoint_configuration_fails_the_mount() {
    let origin = serve(origin);
    let cdn = serve(signed_cdn);
    let conf = conf(
        &origin,
        &cdn,
        &[
            ("ufs.data_endpoint.sign", "cloudfront"),
            ("ufs.data_endpoint.mode", "proxy"),
        ],
    );

    let err = OpendalFileSystem::new(&object_path(), conf)
        .err()
        .expect("must refuse the mount");
    assert!(
        err.to_string().contains("ufs.data_endpoint.mode"),
        "got: {err}"
    );
}

#[test]
fn a_data_endpoint_on_another_scheme_fails_the_mount() {
    let cdn = serve(signed_cdn);
    // A `file` mount has no object reads to move, and the group must not be ignored there.
    let file_path = Path::new("file:///tmp/curvine-data-endpoint").unwrap();
    let conf = HashMap::from([
        ("ufs.data_endpoint".to_string(), cdn.url()),
        ("ufs.data_endpoint.mode".to_string(), "object".to_string()),
    ]);

    let err = OpendalFileSystem::new(&file_path, conf)
        .err()
        .expect("a file mount must refuse a data endpoint");
    assert!(err.to_string().contains("s3://"), "got: {err}");
    assert!(cdn.all().is_empty(), "{:?}", cdn.all());
}
