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
//! refuses a read that is not signed.
//!
//! Run with: `cargo test -p curvine-ufs-opendal --features opendal-s3 --test data_endpoint`

use curvine_fs_api::{FileSystem, Path, Reader, Writer};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_ufs_api::OpendalConf;
use curvine_ufs_opendal::OpendalFileSystem;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Object size the origin reports and the data plane serves.
const OBJECT_LEN: usize = 4096;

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
}

/// A loopback HTTP/1.1 server: `handler` maps a request to `(status, body)`.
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
}

fn serve(handler: fn(&Seen) -> (u16, Vec<u8>)) -> Server {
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

fn handle(stream: TcpStream, handler: fn(&Seen) -> (u16, Vec<u8>), log: Arc<Mutex<Vec<Seen>>>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone the socket"));
    let mut writer = stream;
    loop {
        let Some(request) = read_request(&mut reader) else {
            return;
        };
        log.lock().unwrap().push(request.clone());

        let (status, body) = handler(&request);
        let reason = if status == 200 { "OK" } else { "Error" };
        // A HEAD gets the headers of the GET it stands for, with no body.
        let head = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nETag: \"etag\"\r\n\
             Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\r\n",
            body.len()
        );
        let mut response = head.into_bytes();
        if request.method != "HEAD" {
            response.extend_from_slice(&body);
        }
        if writer.write_all(&response).is_err() {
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
fn origin(req: &Seen) -> (u16, Vec<u8>) {
    match req.method.as_str() {
        "HEAD" => (200, vec![b'o'; OBJECT_LEN]),
        "GET" if req.target.contains("list-type=2") => (200, EMPTY_LISTING.as_bytes().to_vec()),
        "GET" => (200, vec![b'o'; OBJECT_LEN]),
        _ => (500, Vec::new()),
    }
}

/// A private data plane: a read without a CloudFront signature is refused.
fn signed_cdn(req: &Seen) -> (u16, Vec<u8>) {
    let signed = req.target.contains("Signature=") && req.target.contains("Key-Pair-Id=");
    if req.method == "GET" && signed {
        (200, vec![b'c'; OBJECT_LEN])
    } else {
        (403, Vec::new())
    }
}

/// A caching proxy in front of the origin: same path layout, forwards the origin request.
fn plain_proxy(req: &Seen) -> (u16, Vec<u8>) {
    match req.method.as_str() {
        "HEAD" => (200, vec![b'p'; OBJECT_LEN]),
        "GET" => (200, vec![b'p'; OBJECT_LEN]),
        _ => (403, Vec::new()),
    }
}

fn base_conf(origin: &Server, data_endpoint: &Server) -> HashMap<String, String> {
    HashMap::from([
        ("s3.endpoint_url".to_string(), origin.url()),
        ("s3.region_name".to_string(), "us-east-1".to_string()),
        ("s3.credentials.access".to_string(), "test".to_string()),
        ("s3.credentials.secret".to_string(), "test".to_string()),
        (OpendalConf::RETRY_TIMES.to_string(), "0".to_string()),
        (
            OpendalConf::OPERATION_TIMEOUT.to_string(),
            format!("{}ms", Duration::from_secs(10).as_millis()),
        ),
        ("ufs.data_endpoint".to_string(), data_endpoint.url()),
    ])
}

fn conf(
    origin: &Server,
    data_endpoint: &Server,
    extra: &[(&str, &str)],
) -> HashMap<String, String> {
    let mut conf = base_conf(origin, data_endpoint);
    for (key, value) in extra {
        conf.insert(key.to_string(), value.to_string());
    }
    conf
}

fn cloudfront_conf(origin: &Server, cdn: &Server) -> HashMap<String, String> {
    let mut conf = base_conf(origin, cdn);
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

fn read_once(fs: &OpendalFileSystem, path: &Path, rt: &AsyncRuntime, len: usize) -> Vec<u8> {
    rt.block_on(async {
        let mut reader = fs.open(path).await.expect("open");
        let mut buf = vec![0u8; len];
        let n = reader.read(&mut buf).await.expect("read");
        buf.truncate(n);
        buf
    })
}

#[test]
fn reads_are_served_by_a_signed_cloudfront_data_endpoint() {
    let origin = serve(origin);
    let cdn = serve(signed_cdn);
    let path = Path::new("s3://bucket/datasets/a.glb").unwrap();
    let fs = OpendalFileSystem::new(&path, cloudfront_conf(&origin, &cdn)).expect("mount");
    let rt = AsyncRuntime::single();

    let data = read_once(&fs, &path, &rt, 64);

    assert_eq!(data.len(), 64);
    assert!(
        data.iter().all(|b| *b == b'c'),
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
fn reads_keep_the_origin_request_behind_a_caching_proxy() {
    let origin = serve(origin);
    let proxy = serve(plain_proxy);
    let path = Path::new("s3://bucket/datasets/a.glb").unwrap();
    // No `mode`: the default keeps the request the mount would have sent to S3.
    let fs = OpendalFileSystem::new(&path, conf(&origin, &proxy, &[])).expect("mount");
    let rt = AsyncRuntime::single();

    let data = read_once(&fs, &path, &rt, 64);

    assert_eq!(data.len(), 64);
    assert!(data.iter().all(|b| *b == b'p'));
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
    let path = Path::new("s3://bucket/datasets/a.glb").unwrap();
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
    let path = Path::new("s3://bucket/datasets/a.glb").unwrap();
    let mut conf = conf(&origin, &unused, &[]);
    conf.remove("ufs.data_endpoint");

    let fs = OpendalFileSystem::new(&path, conf).expect("mount");
    let rt = AsyncRuntime::single();
    let data = read_once(&fs, &path, &rt, 64);

    assert_eq!(data.len(), 64);
    assert!(data.iter().all(|b| *b == b'o'));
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
    let path = Path::new("s3://bucket/datasets/a.glb").unwrap();
    let conf = conf(
        &origin,
        &cdn,
        &[
            ("ufs.data_endpoint.sign", "cloudfront"),
            ("ufs.data_endpoint.mode", "proxy"),
        ],
    );

    let err = OpendalFileSystem::new(&path, conf)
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
