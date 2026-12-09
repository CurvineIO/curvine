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
//! plane only has to serve `GET /<key>`. The response is passed back to OpenDAL unchanged, so
//! range reads, retries, timeouts and error mapping behave exactly as they do against the origin.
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
//! Every key is validated when the mount is created: an unknown `ufs.data_endpoint.*` key, a
//! signer without its keys, or `cloudfront` without `object` fails the mount instead of silently
//! leaving reads on the primary endpoint.

use crate::curvine_core_error::{err_box, CommonResult};
use base64::Engine;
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

/// How many signed URLs are kept for reuse. A retry of the same object (and a second reader of it)
/// hits the cache instead of paying another RSA signature.
const SIGNATURE_CACHE_LIMIT: usize = 4096;

/// How the data endpoint addresses one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DataEndpointMode {
    /// Keep the request path and query the mount would have sent to its primary endpoint, and
    /// only swap scheme/host. Use it for a proxy that understands the origin's path layout and
    /// authenticates like the origin (the origin signature is preserved).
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
    /// Headers configured through `ufs.data_endpoint.header.*`.
    pub headers: Vec<(String, String)>,
    /// The origin request was signed for the primary endpoint; its `Authorization` and `x-amz-*`
    /// headers describe that host, not this one, and must be dropped.
    pub drop_origin_headers: bool,
}

/// A resolved data endpoint: where reads go and how they are authenticated.
#[derive(Clone)]
pub struct DataEndpoint {
    url: Url,
    mode: DataEndpointMode,
    headers: Vec<(String, String)>,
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
            headers: prefixed_pairs(properties, HEADER_PREFIX),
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
    /// `origin_url` is that absolute URL. `bucket_in_path` is the mount's bucket when the backend
    /// puts it in the path (path-style S3), and `""` when it lives in the host (virtual-host
    /// style); it is only used to strip `/<bucket>` in [`DataEndpointMode::Object`].
    pub fn rewrite(
        &self,
        origin_url: &str,
        bucket_in_path: &str,
    ) -> CommonResult<DataPlaneRequest> {
        let origin = Url::parse(origin_url).map_err(|_| {
            format!("cannot rewrite an invalid URL for the data endpoint: {origin_url}")
        })?;

        let base = self.url.path().trim_end_matches('/');
        let (path, query) = match self.mode {
            DataEndpointMode::Proxy => (
                origin.path().to_string(),
                origin.query().map(str::to_string),
            ),
            DataEndpointMode::Object => {
                let key = object_key(origin.path(), bucket_in_path)?;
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

/// The percent-encoded object key of `origin_path`, without the bucket segment.
fn object_key<'a>(origin_path: &'a str, bucket_in_path: &str) -> CommonResult<&'a str> {
    let path = origin_path.trim_start_matches('/');
    if bucket_in_path.is_empty() {
        return Ok(path);
    }

    match origin_path.strip_prefix(&format!("/{bucket_in_path}/")) {
        Some(key) => Ok(key),
        None => err_box!(
            "cannot address object '{}' at the data endpoint root: the path does not start with \
             /{}/ though the mount is path-style",
            origin_path,
            bucket_in_path
        ),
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
        let key_pair_id = required(properties, CLOUDFRONT_KEY_PAIR_ID)?;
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
        if expire_seconds == 0 {
            return err_box!("{} must be greater than 0", CLOUDFRONT_EXPIRE_SECONDS);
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
                "datasets",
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
            .rewrite("https://datasets.s3.example.com/raw_data/a.glb", "")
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
                "datasets",
            )
            .unwrap();

        assert_eq!(
            request.url,
            "http://cache.example.com:3128/datasets/raw_data/a.glb?response-content-type=text/plain"
        );
        assert_eq!(
            request.headers,
            vec![("x-cache-tag".to_string(), "datasets".to_string())]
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
            .rewrite("https://s3.example.com/bucket/k", "bucket")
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
            .rewrite("https://s3.example.com/bucket/raw/a.glb", "bucket")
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

    #[test]
    fn repeated_reads_reuse_the_signature() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());
        properties.insert(SIGN.to_string(), "cloudfront".to_string());
        properties.insert(CLOUDFRONT_KEY_PAIR_ID.to_string(), "KTEST".to_string());
        properties.insert(CLOUDFRONT_PRIVATE_KEY.to_string(), test_key());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let first = endpoint
            .rewrite("https://s3.example.com/bucket/k", "bucket")
            .unwrap();
        let second = endpoint
            .rewrite("https://s3.example.com/bucket/k", "bucket")
            .unwrap();
        assert_eq!(first.url, second.url);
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
        let first = endpoint.rewrite("https://s3.example.com/b/a", "b").unwrap();
        let second = endpoint.rewrite("https://s3.example.com/b/c", "b").unwrap();
        assert_ne!(first.url, second.url);
    }

    #[test]
    fn object_mode_rejects_a_path_without_the_bucket() {
        let mut properties = base();
        properties.insert(URL.to_string(), "https://cdn.example.com".to_string());
        properties.insert(MODE.to_string(), "object".to_string());

        let endpoint = DataEndpoint::from_properties(&properties).unwrap().unwrap();
        let err = endpoint
            .rewrite("https://s3.example.com/other/a.glb", "datasets")
            .expect_err("must fail");
        assert!(err.to_string().contains("datasets"));
    }
}
