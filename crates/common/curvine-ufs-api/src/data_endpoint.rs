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

//! Optional data-plane endpoint for object reads.
//!
//! A mount can send its object *reads* to a different host than its control-plane endpoint: a
//! CDN, a caching proxy, or a read-only mirror. Everything else — stat, list, delete and every
//! write — keeps using the mount's primary endpoint (`s3.endpoint_url` and friends), so a data
//! endpoint only has to serve `GET /<key>`.
//!
//! The feature is off by default: without `ufs.data_endpoint` a read is issued against the
//! primary endpoint exactly as before. It is supported for `s3://`/`s3a://` mounts; a mount on
//! another scheme that sets it is rejected, because addressing an object at the data plane has to
//! know how the backend lays out a request (path, query, signature headers).
//!
//! ```text
//! # private CDN whose origin is the bucket root, signed per request
//! ufs.data_endpoint                        = https://atlas-cdn-us.example.com
//! ufs.data_endpoint.mode                   = object
//! ufs.data_endpoint.sign                   = cloudfront
//! ufs.data_endpoint.cloudfront.key_pair_id = K1EXAMPLEEXAMPLE
//! ufs.data_endpoint.cloudfront.private_key = <PEM private key, PKCS#1 or PKCS#8>
//!
//! # caching proxy that keeps the origin path layout and forwards the origin signature
//! ufs.data_endpoint = http://cache.example.com:3128
//! ```
//!
//! Two axes compose:
//!
//! * [`DataEndpointMode`] decides the path: `proxy` keeps the request the mount would have sent
//!   (path-style or virtual-host S3, whatever the backend uses), `object` addresses the object at
//!   the root of the data endpoint (`<data_endpoint>/<key>`).
//! * [`DataEndpointSigner`] decides the authentication: `none` adds nothing, `cloudfront` appends
//!   a CloudFront signed-URL query. New schemes are a new enum variant plus a [`DataEndpoint::sign`]
//!   arm; nothing in the read path knows about any particular CDN.
//!
//! Only object `GET`s are rewritten. Listings are `GET`s with a query (`?list-type=2`, `?prefix=`,
//! …) and stay on the control plane, as do `HEAD`, `PUT`, multipart and `DELETE`, so the data
//! plane only has to serve `GET /<key>`. The response is passed back to OpenDAL, so retries,
//! timeouts and error mapping behave exactly as they do against the origin; the adapter only
//! checks that a ranged read was answered with the range it asked for.
//!
//! | Property | Default | Meaning |
//! | --- | --- | --- |
//! | [`URL`] | unset | Absolute `http(s)` URL of the data plane. Setting it enables the feature. |
//! | [`MODE`] | `proxy` | Addressing: `proxy` or `object`. |
//! | [`SIGN`] | `none` | Authentication: `none` or `cloudfront` (requires `object`). |
//! | [`HEADER_PREFIX`]`<name>` / [`QUERY_PREFIX`]`<name>` | — | Static header / query parameter added to every read. |
//! | [`CLOUDFRONT_KEY_PAIR_ID`] / [`CLOUDFRONT_PRIVATE_KEY`] | — | CloudFront key pair ID and PEM key (PKCS#1 or PKCS#8; `\n` escapes accepted). |
//! | [`CLOUDFRONT_EXPIRE_SECONDS`] | `3600` | Lifetime of a generated signed URL. |
//!
//! Every key is validated when the mount is created, so a configuration that could not serve a
//! read fails the mount instead of failing (or silently misrouting) every read later:
//!
//! * an unknown `ufs.data_endpoint.*` key, a signer without its keys, `cloudfront` without
//!   `object`;
//! * a [`URL`] that carries credentials (`user:password@`): they would not be sent, use
//!   [`HEADER_PREFIX`]`authorization`;
//! * with `proxy`, a [`URL`] with a path or any [`QUERY_PREFIX`] key: proxy mode forwards the
//!   origin request unchanged, and either one would alter the path or query its signature covers;
//! * a [`HEADER_PREFIX`] key that is not a valid HTTP header name, or whose value is not a valid
//!   header value (CR/LF and other control characters);
//! * with `cloudfront`, a plain `http` [`URL`] (a signed URL is a bearer credential; loopback
//!   hosts are exempt) or a [`CLOUDFRONT_EXPIRE_SECONDS`] above
//!   [`MAX_CLOUDFRONT_EXPIRE_SECONDS`].

use crate::curvine_core_error::{err_box, CommonResult};
use base64::Engine;
use http::header::{HeaderName, HeaderValue};
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::signature::{SignatureEncoding, Signer};
use rsa::RsaPrivateKey;
use sha1::Sha1;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;

/// Absolute `http(s)` URL of the data plane. Its presence enables the feature.
pub const URL: &str = "ufs.data_endpoint";
/// [`DataEndpointMode`]: `proxy` (default) or `object`.
pub const MODE: &str = "ufs.data_endpoint.mode";
/// [`DataEndpointSigner`]: `none` (default) or `cloudfront`.
pub const SIGN: &str = "ufs.data_endpoint.sign";
/// `ufs.data_endpoint.header.<name>`: a header added to every data-plane read.
pub const HEADER_PREFIX: &str = "ufs.data_endpoint.header.";
/// `ufs.data_endpoint.query.<name>`: a query parameter added to every data-plane read.
pub const QUERY_PREFIX: &str = "ufs.data_endpoint.query.";

pub const CLOUDFRONT_KEY_PAIR_ID: &str = "ufs.data_endpoint.cloudfront.key_pair_id";
pub const CLOUDFRONT_PRIVATE_KEY: &str = "ufs.data_endpoint.cloudfront.private_key";
pub const CLOUDFRONT_EXPIRE_SECONDS: &str = "ufs.data_endpoint.cloudfront.expire_seconds";
pub const DEFAULT_CLOUDFRONT_EXPIRE_SECONDS: u64 = 3600;
/// Longest accepted signed-URL lifetime: `2^31 - 1` seconds, about 68 years. Anything larger is a
/// mistake (milliseconds, a pasted token), and the bound keeps `now + expire_seconds` from
/// overflowing when a URL is signed.
pub const MAX_CLOUDFRONT_EXPIRE_SECONDS: u64 = i32::MAX as u64;

/// How many signed URLs are kept for reuse. A retry of the same object (and a second reader of it)
/// hits the cache instead of paying another RSA signature.
const SIGNATURE_CACHE_LIMIT: usize = 4096;

/// How the data endpoint addresses one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DataEndpointMode {
    /// Keep the request path and query the mount would have sent to its primary endpoint, and
    /// only swap scheme/host. Use it for a proxy that understands the origin's path layout and
    /// authenticates like the origin (the origin signature is preserved). Because that signature
    /// covers the path and the query, the data endpoint must be a bare `scheme://host[:port]` and
    /// `ufs.data_endpoint.query.*` is rejected in this mode.
    #[default]
    Proxy,
    /// Address the object at the root of the data endpoint: `<data_endpoint>/<key>`. Required when
    /// the data plane (a CDN or a static mirror) has the bucket itself as its origin.
    Object,
}

impl DataEndpointMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Proxy => "proxy",
            Self::Object => "object",
        }
    }

    fn parse(value: &str) -> CommonResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "proxy" => Ok(Self::Proxy),
            "object" => Ok(Self::Object),
            other => err_box!("{} must be proxy or object; got '{}'", MODE, other),
        }
    }
}

/// How a data-plane read is authenticated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DataEndpointSigner {
    /// Send the request as built; nothing is added. Correct for a public CDN, a mirror, and for
    /// `mode=proxy` behind an origin-authenticated caching proxy.
    #[default]
    None,
    /// Append a CloudFront signed-URL query (canned policy, RSA-SHA1) to each read.
    CloudFront,
}

impl DataEndpointSigner {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::CloudFront => "cloudfront",
        }
    }

    fn parse(value: &str) -> CommonResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "cloudfront" => Ok(Self::CloudFront),
            other => err_box!("{} must be none or cloudfront; got '{}'", SIGN, other),
        }
    }
}

/// The request that replaces an origin `GET` on the data plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataPlaneRequest {
    pub url: String,
    /// Headers configured through `ufs.data_endpoint.header.*`, validated when the mount was
    /// parsed.
    pub headers: Vec<(HeaderName, HeaderValue)>,
    /// The origin request was signed for the primary endpoint; its `Authorization` and `x-amz-*`
    /// headers describe that host, not this one, and must be dropped.
    pub drop_origin_headers: bool,
}

/// A resolved data endpoint: where reads go and how they are authenticated.
#[derive(Clone)]
pub struct DataEndpoint {
    url: Url,
    mode: DataEndpointMode,
    headers: Vec<(HeaderName, HeaderValue)>,
    query: Vec<(String, String)>,
    signer: Option<CloudFrontSigner>,
}

impl fmt::Debug for DataEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataEndpoint")
            .field("url", &self.url.as_str())
            .field("mode", &self.mode)
            .field(
                "headers",
                &self.headers.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            )
            .field(
                "query",
                &self.query.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            )
            .field("signer", &self.signer.as_ref().map(|_| "cloudfront"))
            .finish()
    }
}

impl DataEndpoint {
    /// Parse the `ufs.data_endpoint.*` properties of a mount.
    ///
    /// Returns `Ok(None)` when [`URL`] is unset: the mount keeps reading from its primary
    /// endpoint. A property that names a data endpoint but is not understood is an error rather
    /// than a silent fallback, so a typo cannot quietly leave the CDN unused.
    pub fn from_properties(properties: &HashMap<String, String>) -> CommonResult<Option<Self>> {
        let url = properties.get(URL).map(|v| v.trim()).unwrap_or("");
        if url.is_empty() {
            if let Some(key) = properties
                .keys()
                .find(|k| is_data_endpoint_key(k) && k.as_str() != URL)
            {
                return err_box!("{} is set but {} is not; both are required", key, URL);
            }
            return Ok(None);
        }
        reject_unknown_keys(properties)?;

        let url = Url::parse(url)
            .map_err(|_| "ufs.data_endpoint must be an absolute http(s) URL with a host")?;
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return err_box!("ufs.data_endpoint must be an absolute http(s) URL with a host");
        }
        if url.query().is_some() || url.fragment().is_some() {
            return err_box!(
                "ufs.data_endpoint must not carry a query or a fragment; use {} for static \
                 parameters",
                QUERY_PREFIX
            );
        }
        // Only the host and port of the URL are used to address a read, so credentials in it
        // would be dropped and every read would leave unauthenticated. The value is not echoed.
        if !url.username().is_empty() || url.password().is_some() {
            return err_box!(
                "{} must not carry credentials (user:password@): they are not sent with a read; \
                 use {}authorization instead",
                URL,
                HEADER_PREFIX
            );
        }

        let mode = match properties.get(MODE).filter(|v| !v.trim().is_empty()) {
            Some(value) => DataEndpointMode::parse(value)?,
            None => DataEndpointMode::default(),
        };
        let signer_kind = match properties.get(SIGN).filter(|v| !v.trim().is_empty()) {
            Some(value) => DataEndpointSigner::parse(value)?,
            None => DataEndpointSigner::default(),
        };

        if signer_kind == DataEndpointSigner::CloudFront && mode != DataEndpointMode::Object {
            return err_box!(
                "{} = cloudfront requires {} = object: a signed URL addresses the object at the \
                 root of the data endpoint",
                SIGN,
                MODE
            );
        }
        if mode == DataEndpointMode::Proxy {
            // Proxy mode forwards the origin request as signed: its path and query are covered by
            // the origin signature, so nothing may be prepended or appended to them.
            if !base_path(&url).is_empty() {
                return err_box!(
                    "{} must not carry a path when {} = proxy (got '{}'): the origin request \
                     path is forwarded unchanged; a path prefix is only applied when {} = object",
                    URL,
                    MODE,
                    url.path(),
                    MODE
                );
            }
            if let Some(key) = properties
                .keys()
                .filter(|key| key.starts_with(QUERY_PREFIX))
                .min()
            {
                return err_box!(
                    "{:?} is only supported when {} = object: proxy mode forwards the \
                     origin-signed request, and an added query parameter invalidates that \
                     signature",
                    key,
                    MODE
                );
            }
        }
        if signer_kind == DataEndpointSigner::CloudFront
            && url.scheme() != "https"
            && !is_loopback(&url)
        {
            return err_box!(
                "{} = cloudfront requires an https {}: a signed URL is a bearer credential and \
                 must not travel in clear text",
                SIGN,
                URL
            );
        }
        let signer = match signer_kind {
            DataEndpointSigner::None => {
                for key in [
                    CLOUDFRONT_KEY_PAIR_ID,
                    CLOUDFRONT_PRIVATE_KEY,
                    CLOUDFRONT_EXPIRE_SECONDS,
                ] {
                    if properties.contains_key(key) {
                        return err_box!("{} is only supported when {} = cloudfront", key, SIGN);
                    }
                }
                None
            }
            DataEndpointSigner::CloudFront => Some(CloudFrontSigner::from_properties(properties)?),
        };

        Ok(Some(Self {
            url,
            mode,
            headers: static_headers(properties)?,
            query: prefixed_pairs(properties, QUERY_PREFIX),
            signer,
        }))
    }

    pub fn mode(&self) -> DataEndpointMode {
        self.mode
    }

    pub fn signer(&self) -> DataEndpointSigner {
        match self.signer {
            Some(_) => DataEndpointSigner::CloudFront,
            None => DataEndpointSigner::None,
        }
    }

    /// Rewrite the object `GET` the mount would have issued against its primary endpoint.
    ///
    /// `origin_url` is that absolute URL. `key_prefix` is the path such a request carries in
    /// front of the object key: the base path of the origin endpoint, if it has one, followed by
    /// `/<bucket>/` for path-style addressing or `/` when the bucket lives in the host. It is only
    /// used to find the key in [`DataEndpointMode::Object`].
    pub fn rewrite(&self, origin_url: &str, key_prefix: &str) -> CommonResult<DataPlaneRequest> {
        let origin = Url::parse(origin_url).map_err(|_| {
            format!("cannot rewrite an invalid URL for the data endpoint: {origin_url}")
        })?;

        // `from_properties` guarantees an empty base path and no static query in proxy mode, so
        // the origin path and query pass through untouched there.
        let base = base_path(&self.url);
        let (path, query) = match self.mode {
            DataEndpointMode::Proxy => (
                origin.path().to_string(),
                origin.query().map(str::to_string),
            ),
            DataEndpointMode::Object => {
                let key = object_key(origin.path(), key_prefix)?;
                (format!("/{key}"), None)
            }
        };

        let mut url = format!(
            "{}://{}{}{}",
            self.url.scheme(),
            authority(&self.url),
            base,
            path
        );

        let mut query = query.unwrap_or_default();
        for (name, value) in &self.query {
            push_query_pair(&mut query, name, value);
        }
        if !query.is_empty() {
            url.push('?');
            url.push_str(&query);
        }

        if self.signer.is_some() {
            url = self.sign(&url)?;
        }

        Ok(DataPlaneRequest {
            url,
            headers: self.headers.clone(),
            drop_origin_headers: self.mode == DataEndpointMode::Object,
        })
    }

    fn sign(&self, url: &str) -> CommonResult<String> {
        match &self.signer {
            Some(signer) => signer.sign(url),
            None => Ok(url.to_string()),
        }
    }
}

/// True for `ufs.data_endpoint` and every key below it.
fn is_data_endpoint_key(key: &str) -> bool {
    key == URL
        || key
            .strip_prefix(URL)
            .is_some_and(|rest| rest.starts_with('.'))
}

/// Reject a key under the prefix that the schema does not understand.
///
/// A typo (`…mdoe`, `…cloudfront.expire_second`) would otherwise be dropped on the floor and the
/// mount would quietly run with the default, which looks exactly like "the data endpoint is on".
fn reject_unknown_keys(properties: &HashMap<String, String>) -> CommonResult<()> {
    const KNOWN: [&str; 6] = [
        URL,
        MODE,
        SIGN,
        CLOUDFRONT_KEY_PAIR_ID,
        CLOUDFRONT_PRIVATE_KEY,
        CLOUDFRONT_EXPIRE_SECONDS,
    ];

    for key in properties.keys() {
        if !is_data_endpoint_key(key) || KNOWN.contains(&key.as_str()) {
            continue;
        }
        // `header.<name>` and `query.<name>` are open-ended by design.
        if is_open_ended_key(key) {
            continue;
        }
        return err_box!("{} is not a supported data endpoint key", key);
    }
    Ok(())
}

fn is_open_ended_key(key: &str) -> bool {
    [HEADER_PREFIX, QUERY_PREFIX].iter().any(|prefix| {
        key.strip_prefix(prefix)
            .is_some_and(|name| !name.is_empty())
    })
}

/// The percent-encoded object key of `origin_path`: whatever follows `key_prefix`.
fn object_key<'a>(origin_path: &'a str, key_prefix: &str) -> CommonResult<&'a str> {
    match origin_path.strip_prefix(key_prefix) {
        Some(key) => Ok(key),
        None => err_box!(
            "cannot address object '{}' at the data endpoint root: the request path does not \
             start with '{}', the prefix the mount's endpoint and addressing style put in front \
             of an object key",
            origin_path,
            key_prefix
        ),
    }
}

/// The path of the data endpoint URL without its trailing slashes; empty for a bare host.
fn base_path(url: &Url) -> &str {
    url.path().trim_end_matches('/')
}

/// True when `url` names this host, where a clear-text request never reaches a network.
fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(addr)) => addr.is_loopback(),
        Some(url::Host::Ipv6(addr)) => addr.is_loopback(),
        None => false,
    }
}

fn authority(url: &Url) -> String {
    match (url.host_str(), url.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
        (None, _) => String::new(),
    }
}

fn push_query_pair(query: &mut String, name: &str, value: &str) {
    if !query.is_empty() {
        query.push('&');
    }
    let encode =
        |raw: &str| -> String { url::form_urlencoded::byte_serialize(raw.as_bytes()).collect() };
    query.push_str(&encode(name));
    query.push('=');
    query.push_str(&encode(value));
}

fn prefixed_pairs(properties: &HashMap<String, String>, prefix: &str) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = properties
        .iter()
        .filter_map(|(key, value)| {
            key.strip_prefix(prefix)
                .filter(|name| !name.is_empty())
                .map(|name| (name.to_string(), value.clone()))
        })
        .collect();
    pairs.sort();
    pairs
}

/// The `ufs.data_endpoint.header.*` pairs as HTTP headers.
///
/// A name or value HTTP cannot carry is rejected here, at mount time, instead of failing every
/// read. Values are not echoed in the error (and are marked sensitive): they may be credentials.
fn static_headers(
    properties: &HashMap<String, String>,
) -> CommonResult<Vec<(HeaderName, HeaderValue)>> {
    let mut headers: Vec<(HeaderName, HeaderValue)> = Vec::new();
    for (name, value) in prefixed_pairs(properties, HEADER_PREFIX) {
        let key = format!("{HEADER_PREFIX}{name}");
        let header = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| format!("{key:?} does not name a valid HTTP header"))?;
        let mut value = HeaderValue::from_str(&value).map_err(|_| {
            format!(
                "the value of {key:?} is not a valid HTTP header value: control characters such \
                 as CR and LF are not allowed"
            )
        })?;
        value.set_sensitive(true);
        // Header names are case-insensitive, property keys are not.
        if headers.iter().any(|(seen, _)| *seen == header) {
            return err_box!(
                "{:?} sets the header '{}' a second time under another spelling",
                key,
                header
            );
        }
        headers.push((header, value));
    }
    Ok(headers)
}

/// CloudFront signed URLs (canned policy).
///
/// The signature is `RSA-SHA1(policy)` where the policy pins the exact URL and an expiry, then
/// base64url-ish encoded the way CloudFront expects (`+`→`-`, `=`→`_`, `/`→`~`).
#[derive(Clone)]
struct CloudFrontSigner {
    key_pair_id: String,
    key: Arc<SigningKey<Sha1>>,
    expire_seconds: u64,
    cache: Arc<Mutex<SignatureCache>>,
}

#[derive(Default)]
struct SignatureCache {
    /// Unsigned URL -> (expiry, signed URL).
    entries: HashMap<String, (u64, String)>,
}

impl fmt::Debug for CloudFrontSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudFrontSigner")
            .field("key_pair_id", &self.key_pair_id)
            .field("expire_seconds", &self.expire_seconds)
            .finish()
    }
}

impl CloudFrontSigner {
    fn from_properties(properties: &HashMap<String, String>) -> CommonResult<Self> {
        // The ID is appended to every signed URL, so it is stored in its URL-encoded form.
        let key_pair_id: String = url::form_urlencoded::byte_serialize(
            required(properties, CLOUDFRONT_KEY_PAIR_ID)?
                .trim()
                .as_bytes(),
        )
        .collect();
        let private_key = required(properties, CLOUDFRONT_PRIVATE_KEY)?;
        // Mount properties travel as single-line flags, so an escaped newline is the common shape.
        let private_key = if private_key.contains('\n') {
            private_key
        } else {
            private_key.replace("\\n", "\n")
        };
        let key = RsaPrivateKey::from_pkcs1_pem(&private_key)
            .or_else(|_| RsaPrivateKey::from_pkcs8_pem(&private_key))
            .map_err(|_| {
                format!(
                    "{} must be a PEM-encoded RSA private key (PKCS#1 or PKCS#8)",
                    CLOUDFRONT_PRIVATE_KEY
                )
            })?;

        let expire_seconds = match properties
            .get(CLOUDFRONT_EXPIRE_SECONDS)
            .filter(|v| !v.trim().is_empty())
        {
            Some(raw) => raw.trim().parse::<u64>().map_err(|_| {
                format!(
                    "{} must be a positive number of seconds",
                    CLOUDFRONT_EXPIRE_SECONDS
                )
            })?,
            None => DEFAULT_CLOUDFRONT_EXPIRE_SECONDS,
        };
        if expire_seconds == 0 || expire_seconds > MAX_CLOUDFRONT_EXPIRE_SECONDS {
            return err_box!(
                "{} must be between 1 and {} seconds",
                CLOUDFRONT_EXPIRE_SECONDS,
                MAX_CLOUDFRONT_EXPIRE_SECONDS
            );
        }

        Ok(Self {
            key_pair_id,
            key: Arc::new(SigningKey::new(key)),
            expire_seconds,
            cache: Arc::new(Mutex::new(SignatureCache::default())),
        })
    }

    fn sign(&self, url: &str) -> CommonResult<String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock is before the UNIX epoch".to_string())?
            .as_secs();

        if let Some(signed) = self.cached(url, now) {
            return Ok(signed);
        }

        // The policy pins the URL being requested, so it must be built from the final URL.
        // `expire_seconds` is bounded by `MAX_CLOUDFRONT_EXPIRE_SECONDS`, so this cannot overflow.
        let expires = now + self.expire_seconds;
        let policy = cloudfront_policy(url, expires);
        let signature = self.key.sign(policy.as_bytes()).to_vec();
        let signature = base64::engine::general_purpose::STANDARD
            .encode(signature)
            .replace('+', "-")
            .replace('=', "_")
            .replace('/', "~");

        let mut signed = url.to_string();
        signed.push(if url.contains('?') { '&' } else { '?' });
        signed.push_str(&format!(
            "Expires={expires}&Signature={signature}&Key-Pair-Id={}",
            self.key_pair_id
        ));

        self.store(url, expires, &signed);
        Ok(signed)
    }

    fn cached(&self, url: &str, now: u64) -> Option<String> {
        let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let (expires, signed) = cache.entries.get(url)?;
        // Do not hand out a URL that is about to expire.
        (*expires > now + 60).then(|| signed.clone())
    }

    fn store(&self, url: &str, expires: u64, signed: &str) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if cache.entries.len() >= SIGNATURE_CACHE_LIMIT {
            cache.entries.clear();
        }
        cache
            .entries
            .insert(url.to_string(), (expires, signed.to_string()));
    }
}

fn required(properties: &HashMap<String, String>, key: &str) -> CommonResult<String> {
    match properties.get(key).filter(|v| !v.trim().is_empty()) {
        Some(value) => Ok(value.clone()),
        None => err_box!("{} is required when {} = cloudfront", key, SIGN),
    }
}

/// The canned-policy document CloudFront signs: one statement pinning `url` and its expiry.
fn cloudfront_policy(url: &str, expires: u64) -> String {
    let mut policy = String::with_capacity(url.len() + 160);
    policy.push_str(r#"{"Statement":[{"Resource":""#);
    policy.push_str(&json_escape(url));
    policy.push_str(r#"","Condition":{"DateLessThan":{"AWS:EpochTime":"#);
    policy.push_str(&expires.to_string());
    policy.push_str(r#"}}}]}"#);
    policy
}

/// Minimal JSON string escaping for the policy document. Keys are percent-encoded, so only a
/// backslash or quote could ever appear; escaping them keeps the document valid regardless.
fn json_escape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for c in raw.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsa::pkcs1::EncodeRsaPrivateKey;
    use rsa::pkcs1v15::VerifyingKey;
    use rsa::signature::Verifier;
    /// A throwaway 2048-bit key, generated once per test process: no key material is stored in
    /// the repository, and nothing here fronts a real distribution.
    fn test_key() -> String {
        static KEY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
            let key =
                RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).expect("generate a test key");
            key.to_pkcs1_pem(rsa::pkcs1::LineEnding::LF)
                .expect("encode a test key")
                .to_string()
        });
        KEY.clone()
    }

    fn base() -> HashMap<String, String> {
        HashMap::new()
    }

    #[test]
    fn absent_url_keeps_the_feature_off() {
        assert!(DataEndpoint::from_properties(&base()).unwrap().is_none());

        let mut properties = base();
        properties.insert(URL.to_string(), "  ".to_string());
        assert!(DataEndpoint::from_properties(&properties)
            .unwrap()
            .is_none());
    }

    #[test]
    fn stray_keys_without_the_url_are_rejected() {
        let mut properties = base();
        properties.insert(MODE.to_string(), "object".to_string());

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains(MODE));
    }

    #[test]
    fn rejects_non_http_url() {
        let mut properties = base();
        properties.insert(URL.to_string(), "ftp://cdn.example.com".to_string());

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains(URL));
    }

    #[test]
    fn rejects_a_url_carrying_a_query() {
        let mut properties = base();
        properties.insert(
            URL.to_string(),
            "https://cdn.example.com?token=x".to_string(),
        );

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains(QUERY_PREFIX));
    }

    #[test]
    fn rejects_an_unknown_key_under_the_prefix() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert("ufs.data_endpoint.mdoe".to_string(), "object".to_string());

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains("ufs.data_endpoint.mdoe"));
    }

    #[test]
    fn rejects_an_unknown_cloudfront_key() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(SIGN.to_string(), "cloudfront".to_string());
        properties.insert(CLOUDFRONT_KEY_PAIR_ID.to_string(), "K1".to_string());
        properties.insert(CLOUDFRONT_PRIVATE_KEY.to_string(), test_key());
        properties.insert(
            "ufs.data_endpoint.cloudfront.expire_second".to_string(),
            "300".to_string(),
        );

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err
            .to_string()
            .contains("ufs.data_endpoint.cloudfront.expire_second"));
    }

    #[test]
    fn open_ended_header_and_query_keys_are_accepted() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(format!("{HEADER_PREFIX}x-anything"), "1".to_string());
        properties.insert(format!("{QUERY_PREFIX}anything"), "2".to_string());

        assert!(DataEndpoint::from_properties(&properties)
            .unwrap()
            .is_some());
    }

    #[test]
    fn defaults_are_proxy_without_signer() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());

        let endpoint = DataEndpoint::from_properties(&properties)
            .unwrap()
            .expect("endpoint");
        assert_eq!(endpoint.mode(), DataEndpointMode::Proxy);
        assert_eq!(endpoint.signer(), DataEndpointSigner::None);
    }

    #[test]
    fn object_mode_strips_the_bucket_and_the_origin_signature() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com/base".to_string());
        properties.insert(MODE.to_string(), "object".to_string());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite(
                "https://s3.example.com/datasets/raw_data/a%20b.glb",
                "/datasets/",
            )
            .unwrap();

        assert_eq!(
            request.url,
            "https://cdn.example.com/base/raw_data/a%20b.glb"
        );
        assert!(request.drop_origin_headers);
    }

    #[test]
    fn object_mode_keeps_the_key_when_the_bucket_lives_in_the_host() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite("https://datasets.s3.example.com/raw_data/a.glb", "/")
            .unwrap();

        assert_eq!(request.url, "https://cdn.example.com/raw_data/a.glb");
    }

    #[test]
    fn proxy_mode_keeps_path_query_and_origin_signature() {
        let mut properties = base();
        properties.insert(URL.to_string(), "http://cache.example.com:3128".to_string());
        properties.insert(
            format!("{HEADER_PREFIX}x-cache-tag"),
            "datasets".to_string(),
        );

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite(
                "https://s3.example.com/datasets/raw_data/a.glb?response-content-type=text/plain",
                "/datasets/",
            )
            .unwrap();

        assert_eq!(
            request.url,
            "http://cache.example.com:3128/datasets/raw_data/a.glb?response-content-type=text/plain"
        );
        assert_eq!(
            request.headers,
            vec![(
                HeaderName::from_static("x-cache-tag"),
                HeaderValue::from_static("datasets")
            )]
        );
        assert!(!request.drop_origin_headers);
    }

    #[test]
    fn static_query_params_are_encoded_and_appended() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(format!("{QUERY_PREFIX}token"), "a b&c".to_string());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite("https://s3.example.com/bucket/k", "/bucket/")
            .unwrap();

        assert_eq!(request.url, "https://cdn.example.com/k?token=a+b%26c");
    }

    #[test]
    fn cloudfront_requires_object_mode() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(SIGN.to_string(), "cloudfront".to_string());
        properties.insert(CLOUDFRONT_KEY_PAIR_ID.to_string(), "K1".to_string());
        properties.insert(CLOUDFRONT_PRIVATE_KEY.to_string(), test_key());

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains(MODE));
    }

    #[test]
    fn cloudfront_requires_its_keys() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(SIGN.to_string(), "cloudfront".to_string());

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains(CLOUDFRONT_KEY_PAIR_ID));
    }

    #[test]
    fn cloudfront_keys_without_the_signer_are_rejected() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(CLOUDFRONT_KEY_PAIR_ID.to_string(), "K1".to_string());

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains(CLOUDFRONT_KEY_PAIR_ID));
    }

    #[test]
    fn cloudfront_signed_url_verifies_and_carries_the_resource() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(SIGN.to_string(), "cloudfront".to_string());
        properties.insert(CLOUDFRONT_KEY_PAIR_ID.to_string(), "KTEST".to_string());
        properties.insert(CLOUDFRONT_PRIVATE_KEY.to_string(), test_key());
        properties.insert(CLOUDFRONT_EXPIRE_SECONDS.to_string(), "600".to_string());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite("https://s3.example.com/bucket/raw/a.glb", "/bucket/")
            .unwrap();

        let (unsigned, query) = request.url.split_once('?').expect("signed query");
        let params: HashMap<&str, &str> = query
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .collect();
        assert_eq!(params.get("Key-Pair-Id"), Some(&"KTEST"));
        let signature = params.get("Signature").expect("Signature");
        assert!(!signature.contains('+') && !signature.contains('/') && !signature.contains('='));
        let expires: u64 = params.get("Expires").unwrap().parse().unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!(expires > now && expires <= now + 600);

        // The signature must verify against the policy that pins this exact URL.
        let policy = cloudfront_policy(unsigned, expires);
        let key = RsaPrivateKey::from_pkcs1_pem(&test_key()).unwrap();
        let verifying = VerifyingKey::<Sha1>::new(key.to_public_key());
        let standard = signature
            .replace('-', "+")
            .replace('_', "=")
            .replace('~', "/");
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(standard)
            .unwrap();
        let sig = rsa::pkcs1v15::Signature::try_from(bytes.as_slice()).unwrap();
        verifying
            .verify(policy.as_bytes(), &sig)
            .expect("the signed URL must verify against the key");
    }

    fn cloudfront_properties() -> HashMap<String, String> {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(SIGN.to_string(), "cloudfront".to_string());
        properties.insert(CLOUDFRONT_KEY_PAIR_ID.to_string(), "KTEST".to_string());
        properties.insert(CLOUDFRONT_PRIVATE_KEY.to_string(), test_key());
        properties
    }

    #[test]
    fn repeated_reads_reuse_the_signature() {
        let endpoint = DataEndpoint::from_properties(&cloudfront_properties())
            .unwrap()
            .unwrap();
        let unsigned = "https://cdn.example.com/k";
        let first = endpoint
            .rewrite("https://s3.example.com/bucket/k", "/bucket/")
            .unwrap();

        // RSA PKCS#1 v1.5 is deterministic: two signatures made within the same second are
        // equal, so comparing URLs cannot tell a cache hit from a second signature. Replace what
        // the first read stored with a marker and require the second read to return it.
        let marker = format!("{unsigned}?served-from-the-cache");
        {
            let signer = endpoint.signer.as_ref().expect("signer");
            let mut cache = signer.cache.lock().unwrap();
            let (_, signed) = cache
                .entries
                .get_mut(unsigned)
                .expect("the first read must store its signed URL");
            assert_eq!(*signed, first.url);
            *signed = marker.clone();
        }

        let second = endpoint
            .rewrite("https://s3.example.com/bucket/k", "/bucket/")
            .unwrap();
        assert_eq!(second.url, marker, "the second read must hit the cache");
    }

    #[test]
    fn a_cached_signature_about_to_expire_is_signed_again() {
        let endpoint = DataEndpoint::from_properties(&cloudfront_properties())
            .unwrap()
            .unwrap();
        let unsigned = "https://cdn.example.com/k";
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        endpoint
            .signer
            .as_ref()
            .expect("signer")
            .cache
            .lock()
            .unwrap()
            .entries
            .insert(
                unsigned.to_string(),
                (now + 30, format!("{unsigned}?about-to-expire")),
            );

        let request = endpoint
            .rewrite("https://s3.example.com/bucket/k", "/bucket/")
            .unwrap();
        assert!(
            request.url.contains("Signature="),
            "an entry with 30 s left must not be handed out: {}",
            request.url
        );
    }

    #[test]
    fn a_different_key_gets_a_different_signature() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(SIGN.to_string(), "cloudfront".to_string());
        properties.insert(CLOUDFRONT_KEY_PAIR_ID.to_string(), "KTEST".to_string());
        properties.insert(CLOUDFRONT_PRIVATE_KEY.to_string(), test_key());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let first = endpoint
            .rewrite("https://s3.example.com/b/a", "/b/")
            .unwrap();
        let second = endpoint
            .rewrite("https://s3.example.com/b/c", "/b/")
            .unwrap();
        assert_ne!(first.url, second.url);
    }

    #[test]
    fn object_mode_rejects_a_path_outside_the_key_prefix() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let err = endpoint
            .rewrite("https://s3.example.com/other/a.glb", "/datasets/")
            .expect_err("must fail");
        assert!(err.to_string().contains("/datasets/"));
    }

    /// `(mode, data endpoint, static query, origin request, key prefix, rewritten URL)`.
    type RewriteCase = (
        &'static str,
        &'static str,
        Option<(&'static str, &'static str)>,
        &'static str,
        &'static str,
        &'static str,
    );

    #[test]
    fn rewrite_addresses_the_object_for_every_mode_and_origin_layout() {
        const CASES: &[RewriteCase] = &[
            // proxy: only scheme and authority change, whatever the origin layout.
            (
                "proxy",
                "http://cache.example.com:3128",
                None,
                "https://s3.example.com/bucket/a/b.glb",
                "/bucket/",
                "http://cache.example.com:3128/bucket/a/b.glb",
            ),
            (
                "proxy",
                "https://cache.example.com/",
                None,
                "https://bucket.s3.example.com/a/b.glb",
                "/",
                "https://cache.example.com/a/b.glb",
            ),
            (
                "proxy",
                "https://cache.example.com",
                None,
                "https://origin.example.com/gateway/bucket/a/b.glb",
                "/gateway/bucket/",
                "https://cache.example.com/gateway/bucket/a/b.glb",
            ),
            // object: the key at the root of the data endpoint, or below its base path.
            (
                "object",
                "https://cdn.example.com",
                None,
                "https://s3.example.com/bucket/a/b.glb",
                "/bucket/",
                "https://cdn.example.com/a/b.glb",
            ),
            (
                "object",
                "https://cdn.example.com/base/",
                None,
                "https://s3.example.com/bucket/a/b.glb",
                "/bucket/",
                "https://cdn.example.com/base/a/b.glb",
            ),
            (
                "object",
                "https://cdn.example.com",
                None,
                "https://bucket.s3.example.com/a/b.glb",
                "/",
                "https://cdn.example.com/a/b.glb",
            ),
            // An origin endpoint with a base path, path-style and virtual-host style: the base
            // path is part of the prefix, never of the key.
            (
                "object",
                "https://cdn.example.com",
                None,
                "https://origin.example.com/gateway/bucket/a/b.glb",
                "/gateway/bucket/",
                "https://cdn.example.com/a/b.glb",
            ),
            (
                "object",
                "https://cdn.example.com",
                None,
                "https://bucket.origin.example.com/gateway/a/b.glb",
                "/gateway/",
                "https://cdn.example.com/a/b.glb",
            ),
            // A key whose first segment is spelled like the bucket keeps that segment.
            (
                "object",
                "https://cdn.example.com",
                None,
                "https://bucket.s3.example.com/bucket/a.glb",
                "/",
                "https://cdn.example.com/bucket/a.glb",
            ),
            (
                "object",
                "https://cdn.example.com/base",
                Some(("token", "a b&c")),
                "https://s3.example.com/bucket/k%20v",
                "/bucket/",
                "https://cdn.example.com/base/k%20v?token=a+b%26c",
            ),
        ];

        for (mode, data_endpoint, query, origin, key_prefix, expected) in CASES {
            let mut properties = base();
            properties.insert(URL.to_string(), data_endpoint.to_string());
            properties.insert(MODE.to_string(), mode.to_string());
            if let Some((name, value)) = query {
                properties.insert(format!("{QUERY_PREFIX}{name}"), value.to_string());
            }

            let endpoint = DataEndpoint::from_properties(&properties)
                .unwrap_or_else(|err| panic!("{mode} {data_endpoint}: {err}"))
                .unwrap();
            let request = endpoint.rewrite(origin, key_prefix).unwrap();
            assert_eq!(request.url, *expected, "{mode} {data_endpoint} <- {origin}");
            assert_eq!(request.drop_origin_headers, *mode == "object");
        }
    }

    #[test]
    fn proxy_mode_rejects_an_endpoint_path() {
        for url in [
            "https://cache.example.com/cache",
            "https://cache.example.com/cache/",
        ] {
            let mut properties = base();
            properties.insert(URL.to_string(), url.to_string());

            let err = DataEndpoint::from_properties(&properties).expect_err(url);
            assert!(err.to_string().contains("/cache"), "{err}");
            assert!(err.to_string().contains(MODE), "{err}");

            // The same URL is a base path in object mode.
            properties.insert(MODE.to_string(), "object".to_string());
            assert!(DataEndpoint::from_properties(&properties).is_ok());
        }
    }

    #[test]
    fn proxy_mode_rejects_static_query_parameters() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cache.example.com".to_string());
        properties.insert(format!("{QUERY_PREFIX}token"), "secret-value".to_string());

        for mode in [None, Some("proxy")] {
            if let Some(mode) = mode {
                properties.insert(MODE.to_string(), mode.to_string());
            }
            let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
            let message = err.to_string();
            assert!(
                message.contains("ufs.data_endpoint.query.token"),
                "{message}"
            );
            assert!(message.contains(MODE), "{message}");
            assert!(!message.contains("secret-value"), "{message}");
        }
    }

    #[test]
    fn rejects_credentials_in_the_url() {
        for url in [
            "https://user:hunter2@cache.example.com:3128",
            "https://user@cache.example.com",
            "https://:hunter2@cache.example.com",
        ] {
            let mut properties = base();
            properties.insert(URL.to_string(), url.to_string());

            let err = DataEndpoint::from_properties(&properties).expect_err(url);
            let message = err.to_string();
            assert!(
                message.contains("ufs.data_endpoint.header.authorization"),
                "{message}"
            );
            assert!(
                !message.contains("hunter2") && !message.contains("user@"),
                "the credentials must not be echoed: {message}"
            );
        }
    }

    #[test]
    fn rejects_invalid_header_names() {
        for name in ["bad name", "x-a\r\nx-injected", "x:y", "näme", "x-a\n"] {
            let mut properties = base();
            properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
            properties.insert(format!("{HEADER_PREFIX}{name}"), "v".to_string());

            let err = DataEndpoint::from_properties(&properties).expect_err(name);
            let message = err.to_string();
            assert!(message.contains("valid HTTP header"), "{message}");
            assert!(
                !message.contains('\r') && !message.contains('\n'),
                "the key must be escaped in the message: {message:?}"
            );
        }
    }

    #[test]
    fn rejects_invalid_header_values() {
        for value in ["secret\r\nx-injected: 1", "secret\nmore", "secret\u{7f}"] {
            let mut properties = base();
            properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
            properties.insert(format!("{HEADER_PREFIX}authorization"), value.to_string());

            let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
            let message = err.to_string();
            assert!(
                message.contains("ufs.data_endpoint.header.authorization"),
                "{message}"
            );
            assert!(
                !message.contains("secret"),
                "the value must not be echoed: {message}"
            );
        }
    }

    #[test]
    fn rejects_one_header_under_two_spellings() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(format!("{HEADER_PREFIX}X-Tag"), "a".to_string());
        properties.insert(format!("{HEADER_PREFIX}x-tag"), "b".to_string());

        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains("x-tag"), "{err}");
    }

    #[test]
    fn static_headers_are_typed_and_hidden_from_debug_output() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(
            format!("{HEADER_PREFIX}Authorization"),
            "Bearer secret-value".to_string(),
        );

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite("https://s3.example.com/bucket/k", "/bucket/")
            .unwrap();
        assert_eq!(request.headers.len(), 1);
        assert_eq!(request.headers[0].0, http::header::AUTHORIZATION);
        assert_eq!(request.headers[0].1, "Bearer secret-value");
        assert!(!format!("{request:?}").contains("secret-value"));
        assert!(!format!("{endpoint:?}").contains("secret-value"));
    }

    #[test]
    fn rejects_an_expiry_that_cannot_be_added_to_the_clock() {
        for raw in [
            u64::MAX.to_string(),
            (MAX_CLOUDFRONT_EXPIRE_SECONDS + 1).to_string(),
            "0".to_string(),
        ] {
            let mut properties = cloudfront_properties();
            properties.insert(CLOUDFRONT_EXPIRE_SECONDS.to_string(), raw.clone());

            let err = DataEndpoint::from_properties(&properties).expect_err(&raw);
            assert!(err.to_string().contains(CLOUDFRONT_EXPIRE_SECONDS), "{err}");
        }

        // The largest accepted value still signs: the expiry does not overflow.
        let mut properties = cloudfront_properties();
        properties.insert(
            CLOUDFRONT_EXPIRE_SECONDS.to_string(),
            MAX_CLOUDFRONT_EXPIRE_SECONDS.to_string(),
        );
        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite("https://s3.example.com/bucket/k", "/bucket/")
            .unwrap();
        assert!(request.url.contains("Expires="), "{}", request.url);
    }

    #[test]
    fn cloudfront_requires_https_except_on_loopback() {
        let mut properties = cloudfront_properties();
        properties.insert(URL.to_string(), "http://cdn.example.com".to_string());
        let err = DataEndpoint::from_properties(&properties).expect_err("must fail");
        assert!(err.to_string().contains("https"), "{err}");

        for url in [
            "http://127.0.0.1:8080",
            "http://localhost:8080",
            "http://[::1]:8080",
        ] {
            properties.insert(URL.to_string(), url.to_string());
            assert!(DataEndpoint::from_properties(&properties).is_ok(), "{url}");
        }

        // Without a signer the URL carries no credential, so plain http stays allowed.
        let mut unsigned = base();
        unsigned.insert(URL.to_string(), "http://cache.example.com:3128".to_string());
        assert!(DataEndpoint::from_properties(&unsigned).is_ok());
    }

    #[test]
    fn the_key_pair_id_cannot_add_query_parameters() {
        let mut properties = cloudfront_properties();
        properties.insert(
            CLOUDFRONT_KEY_PAIR_ID.to_string(),
            " K1&Expires=9 ".to_string(),
        );

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let request = endpoint
            .rewrite("https://s3.example.com/bucket/k", "/bucket/")
            .unwrap();
        assert!(
            request.url.ends_with("&Key-Pair-Id=K1%26Expires%3D9"),
            "{}",
            request.url
        );
    }
}
