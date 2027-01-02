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

pub use crate::s3::error_code::Error;
use crate::utils::signed_chunk_reader::{
    ChecksumTrailer, ChunkAuth, SignedChunkReader, SIGNED_CHUNKS, SIGNED_TRAILER, UNSIGNED_TRAILER,
};
use crate::utils::signed_spool::{SignedSpool, SPOOL_BUSY};
use std::{
    fmt::{Debug, Display},
    str::FromStr,
};

pub use crate::s3::dto::ArchiveStatus;

pub use crate::s3::dto::{DateTime, DEFAULT_OWNER_ID};
static OWNER_ID: &str = DEFAULT_OWNER_ID;

pub trait VRequest: crate::auth::sig_v4::VHeader {
    fn method(&self) -> String;
    fn url_path(&self) -> String;
    fn get_query(&self, k: &str) -> Option<String>;
    fn all_query(&self, cb: impl FnMut(&str, &str) -> bool);
}
pub trait BodyWriter {
    type BodyWriter<'a>: crate::utils::io::PollWrite + Send + Unpin
    where
        Self: 'a;
    fn get_body_writer(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Self::BodyWriter<'_>, String>> + Send;
}
pub trait BodyReader {
    type BodyReader: crate::utils::io::PollRead + Send;
    fn get_body_reader<'b>(
        self,
    ) -> std::pin::Pin<
        Box<dyn 'b + Send + std::future::Future<Output = Result<Self::BodyReader, String>>>,
    >;
}
pub trait HeaderTaker {
    type Head: crate::auth::sig_v4::VHeader;
    fn take_header(&self) -> Self::Head;
}
pub trait VRequestPlus: VRequest {
    fn body<'a>(
        self,
    ) -> std::pin::Pin<
        Box<dyn 'a + Send + std::future::Future<Output = Result<Vec<u8>, std::io::Error>>>,
    >;
}
pub trait VResponse: crate::auth::sig_v4::VHeader + BodyWriter {
    fn set_status(&mut self, status: u16);
    fn send_header(&mut self);
}

pub use crate::s3::dto::HeadObjectResult;

extern crate serde;
use serde::Serialize;

use crate::utils::io::PollWrite;

pub use crate::s3::dto::{Bucket, Buckets, CommonPrefix, ListAllMyBucketsResult, Owner};
pub use crate::s3::dto::{ListObjectContent, ListObjectResult, ListObjectsV1Result};

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct ListObjectOption {
    pub bucket: String,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuation_token: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub delimiter: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding_type: Option<String>, // Usually "url"

    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_bucket_owner: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub fetch_owner: Option<bool>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_keys: Option<i32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub optional_object_attributes: Option<Vec<String>>, // e.g. ["RestoreStatus"]

    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_payer: Option<String>, // e.g. "requester"

    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_after: Option<String>,
}

/// OPTIMIZED: No async_trait - zero Box allocation
pub trait ListObjectHandler: Send + Sync {
    fn handle(
        &self,
        opt: &ListObjectOption,
        bucket: &str,
    ) -> impl std::future::Future<Output = Result<crate::s3::listing::ListObjectPage, String>> + Send;
}

pub use crate::s3::dto::{DeleteMarker, ListObjectVersionsResult, ObjectVersion};

#[derive(Debug, Clone)]
pub struct ListObjectVersionsOption {
    pub bucket: String,

    pub delimiter: Option<String>,
    pub encoding_type: Option<String>,
    pub key_marker: Option<String>,
    pub max_keys: Option<i32>,
    pub prefix: Option<String>,
    pub version_id_marker: Option<String>,
}

impl ListObjectVersionsOption {
    /// Versions and objects walk the same ordered key space, so the versions
    /// handler reuses the ListObjectsV2 traversal: with one version per key,
    /// `key-marker` pages exactly like `start-after`. The client's
    /// `version-id-marker` is accepted and echoed but ignored: with a single
    /// version per key there is no further version to select.
    pub fn to_list_option(&self) -> ListObjectOption {
        ListObjectOption {
            bucket: self.bucket.clone(),
            delimiter: self.delimiter.clone(),
            encoding_type: self.encoding_type.clone(),
            max_keys: self.max_keys,
            prefix: self.prefix.clone(),
            start_after: self.key_marker.clone(),
            ..Default::default()
        }
    }
}

/// OPTIMIZED: No async_trait - zero Box allocation
pub trait ListObjectVersionsHandler: Send + Sync {
    fn handle(
        &self,
        opt: &ListObjectVersionsOption,
        bucket: &str,
    ) -> impl std::future::Future<Output = Result<ListObjectVersionsResult, String>> + Send;
}

/// Escape the versions listing the way ListObjects V1/V2 escape theirs
/// (`encode_url_component`): unreserved bytes and `/` stay literal, everything
/// else becomes upper-case `%XX`. S3 clients decode these fields with
/// `quote(safe='/')`, so a key containing `/` must keep the separator itself
/// unescaped or it will never match the key the client uploaded.
fn encode_versions_result(result: &mut ListObjectVersionsResult) {
    use crate::utils::s3_utils::encode_url_component;
    for version in &mut result.versions {
        version.key = encode_url_component(&version.key);
    }
    for group in &mut result.common_prefixes {
        group.prefix = encode_url_component(&group.prefix);
    }
    result.prefix = result
        .prefix
        .take()
        .map(|value| encode_url_component(&value));
    result.key_marker = result
        .key_marker
        .take()
        .map(|value| encode_url_component(&value));
    result.next_key_marker = result
        .next_key_marker
        .take()
        .map(|value| encode_url_component(&value));
    result.delimiter = result
        .delimiter
        .take()
        .map(|value| encode_url_component(&value));
}

/// Parses `max-keys` the way S3 does: absent is `None`, an oversized value is
/// clamped to 1000, and a negative or unparsable value is an error
/// (`InvalidArgument`). Shared by ListObjects V1/V2 and ListObjectVersions.
fn parse_max_keys(value: Option<String>) -> Result<Option<i32>, ()> {
    match value {
        None => Ok(None),
        // AWS clamps an oversized max-keys instead of rejecting it, so a
        // client that sends a large sentinel keeps working.
        Some(value) => match value.parse::<i64>() {
            Ok(value) if value >= 0 => Ok(Some(value.min(1000) as i32)),
            _ => Err(()),
        },
    }
}

pub async fn handle_get_list_object_versions<
    T: VRequest,
    F: VResponse,
    H: ListObjectVersionsHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    let url_path = req.url_path();
    let bucket_name = url_path.trim_start_matches('/');

    let Ok(max_keys) = parse_max_keys(req.get_query("max-keys")) else {
        send_error(
            resp,
            "InvalidArgument: max-keys must be a non-negative integer",
        )
        .await;
        return;
    };
    let opt = ListObjectVersionsOption {
        bucket: bucket_name.to_string(),
        delimiter: req.get_query("delimiter"),
        encoding_type: req.get_query("encoding-type"),
        // The HTTP parser already decoded the query parameter. EncodingType
        // applies only to the response; decoding again changes literal %XX keys.
        key_marker: req.get_query("key-marker"),
        max_keys,
        prefix: req.get_query("prefix"),
        version_id_marker: req.get_query("version-id-marker"),
    };

    // S3 rejects a version-id-marker that has no key-marker to qualify.
    if opt.version_id_marker.is_some() && opt.key_marker.is_none() {
        send_error(
            resp,
            "InvalidArgument: version-id-marker requires key-marker",
        )
        .await;
        return;
    }

    match handler.handle(&opt, bucket_name).await {
        Ok(mut result) => {
            // S3 always answers MaxKeys, defaulting to 1000 and clamped at 1000,
            // the same effective value the traversal paginated with.
            result.max_keys = Some(opt.max_keys.unwrap_or(1000).min(1000) as u32);
            // SDKs send `encoding-type=url` for this operation by default, so
            // keys must be escaped exactly as ListObjects V1/V2 escapes them.
            if result.encoding_type.as_deref() == Some("url") {
                encode_versions_result(&mut result);
            }

            resp.set_header("content-type", "application/xml");
            resp.set_status(200);

            match quick_xml::se::to_string(&result) {
                Ok(xml) => {
                    if let Ok(mut writer) = resp.get_body_writer().await {
                        let _ = writer.poll_write(xml.as_bytes()).await;
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to serialize ListObjectVersions response: {}", e);
                    send_error(resp, "failed to serialize the versions response").await;
                }
            }
        }
        Err(e) => {
            // A missing bucket is the common failure here; answering 500 hid
            // it, exactly as the ListObjects paths did before they mapped it.
            tracing::warn!("ListObjectVersions handler error: {}", e);
            send_error(resp, &e).await;
        }
    }
}

/// Handle S3 LIST Objects V2 requests with prefix filtering and pagination
///
/// This function processes S3 ListObjectsV2 requests, providing AWS S3 compatible
/// object listing with advanced filtering, pagination, and metadata support.
///
/// ## Features
/// - **Prefix Filtering**: Filter objects by key prefix for directory-like browsing
/// - **Pagination Support**: Handle large object lists with continuation tokens
/// - **Metadata Inclusion**: Return object size, modification time, ETag, and storage class
/// - **Delimiter Support**: Enable hierarchical listing with common prefixes
/// - **Performance Optimized**: Efficient backend queries with result limiting
///
/// ## Query Parameters
/// - `list-type=2`: Specifies ListObjectsV2 API version
/// - `prefix`: Filter objects by key prefix
/// - `max-keys`: Limit number of objects returned (default: 1000)
/// - `continuation-token`: Token for paginated results
/// - `delimiter`: Character for hierarchical grouping
///
/// ## HTTP Response Codes
/// - `200 OK`: Object list retrieved successfully
/// - `404 Not Found`: Bucket does not exist
/// - `405 Method Not Allowed`: Non-GET request
/// - `500 Internal Server Error`: Backend listing error
pub async fn handle_get_list_object<T, F, H>(req: T, resp: &mut F, handler: &H)
where
    T: VRequest,
    F: VResponse,
    H: ListObjectHandler + Send + Sync,
{
    handle_list_objects(req, resp, handler, true).await
}

/// ListObjects (V1): the same traversal with marker-based pagination.
///
/// V1 has no continuation token: the client sends back the last key it saw as
/// `marker`, and the server answers `NextMarker` when a delimiter groups keys.
pub async fn handle_get_list_object_v1<T, F, H>(req: T, resp: &mut F, handler: &H)
where
    T: VRequest,
    F: VResponse,
    H: ListObjectHandler + Send + Sync,
{
    handle_list_objects(req, resp, handler, false).await
}

/// ``Some("")`` and ``None`` mean the same thing to S3: the parameter is absent.
fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.is_empty())
}

async fn handle_list_objects<T, F, H>(req: T, resp: &mut F, handler: &H, v2: bool)
where
    T: VRequest,
    F: VResponse,
    H: ListObjectHandler + Send + Sync,
{
    if req.method() != "GET" {
        send_error(
            resp,
            "MethodNotAllowed: the request method is not supported for this resource",
        )
        .await;
        return;
    }

    let rpath = req.url_path();
    let trimmed = rpath.trim_matches('/');

    let bucket = if !trimmed.is_empty() {
        trimmed.to_string()
    } else if let Some(b) = req.get_query("bucket") {
        b
    } else {
        send_error(resp, "InvalidArgument: the bucket name is required").await;
        return;
    };

    // A negative or unparsable max-keys is a request error. The protocol error
    // code (InvalidArgument) is attached by the error layer; this layer only
    // owns the status.
    let Ok(max_keys) = parse_max_keys(req.get_query("max-keys")) else {
        send_error(
            resp,
            "InvalidArgument: max-keys must be a non-negative integer",
        )
        .await;
        return;
    };
    let opt = ListObjectOption {
        bucket: bucket.clone(),
        // An empty value is "absent" in S3: `delimiter=` must not group on the
        // empty string, and `continuation-token=` / `start-after=` start from
        // the beginning instead of erroring on a token that decodes to nothing.
        // Kept exactly as sent: `continuation-token=` must be echoed back as an
        // empty element, and treating it as absent for pagination is decided in
        // `listing::marker`.
        continuation_token: if v2 {
            req.get_query("continuation-token")
        } else {
            None
        },
        // An empty delimiter must not group on the empty string, and S3 omits
        // the element altogether, so it is dropped here.
        delimiter: non_empty(req.get_query("delimiter")),
        expected_bucket_owner: req.get_query("expected-bucket-owner"),
        max_keys,
        optional_object_attributes: None,
        request_payer: req.get_header("x-amz-request-payer"),
        // V1 continues from the last key the client saw (`marker`); V2 from
        // `start-after` or the opaque token.
        start_after: if v2 {
            req.get_query("start-after")
        } else {
            req.get_query("marker")
        },
        encoding_type: req.get_query("encoding-type"),
        fetch_owner: req.get_query("fetch-owner").and_then(|v| {
            if v == "true" {
                Some(true)
            } else if v == "false" {
                Some(false)
            } else {
                None
            }
        }),
        // Echoed verbatim: `<Prefix>` is always present in the response, and a
        // client that sends `prefix=` expects `<Prefix></Prefix>` back.
        prefix: req.get_query("prefix"),
    };

    let ret = handler.handle(&opt, bucket.as_str()).await;
    match ret {
        Ok(ans) => {
            // Traversal, grouping and pagination happen together in the backend;
            // the HTTP layer must not collect or paginate the bucket a second time.
            let total_count = ans.contents.len() + ans.common_prefixes.len();
            let max_keys = Some(opt.max_keys.unwrap_or(1000).min(1000) as u32);
            let is_url = opt.encoding_type.as_deref() == Some("url");
            let encode = |value: &str| crate::utils::s3_utils::encode_url_component(value);
            let encoded =
                |value: Option<String>| value.map(|v| if is_url { encode(&v) } else { v });
            let encoded_string = |value: String| if is_url { encode(&value) } else { value };
            let mut contents = ans.contents;
            let mut common_prefixes = ans.common_prefixes;
            // ListObjectsV1 always carries an owner per key; ListObjectsV2
            // carries one only when the client opts in with fetch-owner=true.
            // The backend populates one for every key either way, so the
            // absence has to be explicit here: quick-xml serializes a bare
            // `Option` as an empty element, which SDKs parse as a present
            // but incomplete owner.
            if v2 && opt.fetch_owner != Some(true) {
                for item in &mut contents {
                    item.owner = None;
                }
            }
            if is_url {
                for item in &mut contents {
                    item.key = encode(&item.key);
                }
                for group in &mut common_prefixes {
                    group.prefix = encode(&group.prefix);
                }
            }
            let document = if v2 {
                quick_xml::se::to_string(&ListObjectResult {
                    xmlns: "http://s3.amazonaws.com/doc/2006-03-01/".to_string(),
                    name: bucket,
                    prefix: encoded_string(opt.prefix.unwrap_or_default()),
                    key_count: Some(total_count as u32),
                    max_keys,
                    delimiter: encoded(opt.delimiter),
                    encoding_type: opt.encoding_type,
                    start_after: encoded(opt.start_after),
                    continuation_token: opt.continuation_token,
                    next_continuation_token: ans.next_continuation_token,
                    is_truncated: ans.is_truncated,
                    contents,
                    common_prefixes,
                })
            } else {
                quick_xml::se::to_string(&ListObjectsV1Result {
                    xmlns: "http://s3.amazonaws.com/doc/2006-03-01/".to_string(),
                    name: bucket,
                    prefix: encoded_string(opt.prefix.unwrap_or_default()),
                    marker: encoded_string(opt.start_after.unwrap_or_default()),
                    // AWS returns NextMarker only when a delimiter groups keys;
                    // without one the client continues from the last key.
                    next_marker: match ans.is_truncated {
                        true if opt.delimiter.is_some() => encoded(ans.next_marker),
                        _ => None,
                    },
                    max_keys,
                    delimiter: encoded(opt.delimiter),
                    encoding_type: opt.encoding_type,
                    is_truncated: ans.is_truncated,
                    contents,
                    common_prefixes,
                })
            };
            match document {
                Ok(data) => {
                    log::debug!("ListObjectsV2 XML => {data}");
                    resp.set_header("content-type", "application/xml");
                    resp.set_header("content-length", data.len().to_string().as_str());
                    resp.set_status(200);
                    resp.send_header();
                    let ret = match resp.get_body_writer().await {
                        Ok(mut body) => {
                            if let Err(err) = body.poll_write(data.as_bytes()).await {
                                log::info!("write to response body error {err}");
                            }
                            Ok(())
                        }
                        Err(err) => Err(err),
                    };
                    if let Err(err) = ret {
                        log::error!("write body error {err}");
                        resp.set_status(500);
                        resp.send_header();
                    }
                }

                Err(err) => {
                    log::error!("xml marshal failed {err}");
                }
            }
        }
        Err(err) => {
            // Without a status this answered whatever the response defaulted
            // to, so "bucket does not exist" looked like an empty listing or a
            // silent failure.
            log::warn!("get_list_object failed: {err}");
            send_error(resp, &err).await;
        }
    }
}

pub trait ListBucketHandler: Send + Sync {
    fn handle(
        &self,
        opt: &ListBucketsOption,
    ) -> impl std::future::Future<Output = Result<Vec<Bucket>, String>> + Send;
}
#[derive(Debug)]
pub struct ListBucketsOption {
    pub bucket_region: Option<String>,
    pub continuation_token: Option<String>,
    pub max_buckets: Option<i32>,
    pub prefix: Option<String>,
}

/// Handle S3 LIST Buckets requests with metadata and ownership information
///
/// This function processes S3 ListBuckets (GET /) requests, providing complete
/// bucket listing with creation dates, regions, and owner information.
///
/// ## Features
/// - **Complete Bucket Listing**: Returns all accessible buckets for the user
/// - **Real Metadata**: Shows actual creation dates from filesystem timestamps
/// - **Region Information**: Includes bucket region configuration
/// - **Owner Details**: Provides bucket ownership information
/// - **Performance Optimized**: Efficient directory scanning and metadata retrieval
///
/// ## Parameters
/// - `req`: HTTP request for bucket listing
/// - `resp`: HTTP response writer for bucket list XML
/// - `handler`: Backend implementation for bucket enumeration
///
/// ## Response Format
/// Returns XML with bucket information including:
/// - Bucket name and creation date
/// - Region/location constraint
/// - Owner display name and ID
///
/// ## HTTP Response Codes
/// - `200 OK`: Bucket list retrieved successfully
/// - `403 Forbidden`: Access denied to bucket listing
/// - `405 Method Not Allowed`: Non-GET request
/// - `500 Internal Server Error`: Backend listing error
/// - OPTIMIZED: Generic handler parameter eliminates async_trait Box allocation
pub async fn handle_get_list_buckets<
    T: VRequest,
    F: VResponse,
    H: ListBucketHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    if req.method() != "GET" {
        send_error(
            resp,
            "MethodNotAllowed: the request method is not supported for this resource",
        )
        .await;
        return;
    }

    let opt = ListBucketsOption {
        bucket_region: req.get_query("bucket-region"),
        continuation_token: req.get_query("continuation-token"),
        max_buckets: req
            .get_query("max-buckets")
            .and_then(|v| v.parse::<i32>().ok()),
        prefix: req.get_query("prefix"),
    };

    match handler.handle(&opt).await {
        Ok(v) => {
            let res = ListAllMyBucketsResult {
                xmlns: crate::s3::dto::S3_NAMESPACE.to_string(),
                owner: Owner {
                    id: OWNER_ID.to_string(),
                    display_name: "bws".to_string(),
                },
                buckets: Buckets { bucket: v },
            };

            match quick_xml::se::to_string(&res) {
                Ok(v) => {
                    resp.set_header("content-type", "application/xml");
                    match resp.get_body_writer().await {
                        Ok(mut w) => {
                            if let Err(err) = w.poll_write(v.as_bytes()).await {
                                log::info!("write to client body error {err}");
                            }
                        }
                        Err(e) => log::error!("get_body_writer error: {e}"),
                    }
                }
                Err(e) => {
                    log::error!("xml serde error: {e}");
                    send_error(resp, "failed to serialize the buckets response").await;
                }
            }
        }

        Err(e) => {
            log::error!("list buckets handle error: {e}");
            send_error(resp, &e).await;
        }
    }
}

pub use crate::s3::dto::{
    ChecksumAlgorithm, ObjectLockLegalHoldStatus, ObjectLockMode, PutObjectOption, RequestPayer,
};
pub trait PutObjectHandler: Send + Sync {
    /// Writes the object and returns its ETag, which the S3 response echoes.
    fn handle(
        &self,
        opt: PutObjectOption,
        bucket: String,
        object: String,
        body: crate::utils::io::PollReaderEnum,
    ) -> impl std::future::Future<Output = Result<String, String>> + Send;
}

/// Parse bucket and object names from URL path for PUT operations
///
/// ## Parameters
/// - `url_path`: The URL path from the request
///
/// ## Returns
/// - `Ok((bucket, object))`: Successfully parsed bucket and object names
/// - `Err(())`: Invalid path format
fn parse_put_object_path(url_path: &str) -> Result<(&str, &str), ()> {
    // Only the leading slash belongs to the URL. Trimming both ends turned a
    // directory marker (`dir/`) into a file named `dir`, so the handler's
    // `ends_with('/')` branch never ran and every later PUT under `dir/`
    // failed with "Parent path is not a directory".
    let url_path = url_path.trim_start_matches('/');
    let next = match url_path.find('/') {
        Some(pos) => pos,
        None => return Err(()),
    };
    let bucket = &url_path[..next];
    let object = &url_path[next + 1..];
    Ok((bucket, object))
}

/// Handle S3 PUT Object requests with streaming upload and metadata support
///
/// This function processes S3 PUT Object requests, providing full AWS S3 compatibility
/// including streaming upload, custom metadata, content validation, and authentication.
///
/// ## Features
/// - **Streaming Upload**: Memory-efficient handling of large files
/// - **Metadata Support**: Processes x-amz-meta-* headers for custom metadata
/// - **Content Validation**: MD5 checksum verification and content-type detection
/// - **Authentication**: AWS Signature V4 validation for secure uploads
/// - **Atomic Operations**: Ensures data integrity during upload process
///
/// ## Parameters
/// - `req`: HTTP request containing object data and metadata
/// - `resp`: HTTP response writer for upload confirmation
/// - `handler`: Backend implementation for object storage
///
/// ## HTTP Response Codes
/// - `200 OK`: Object uploaded successfully
/// - `400 Bad Request`: Invalid request format or metadata
/// - `403 Forbidden`: Authentication failure
/// - `405 Method Not Allowed`: Non-PUT request
/// - `500 Internal Server Error`: Storage backend error
pub async fn handle_put_object<T, F, H>(
    _v4head: crate::auth::sig_v4::V4Head,
    req: T,
    resp: &mut F,
    handler: &H,
) where
    T: VRequest + BodyReader,
    F: VResponse,
    H: PutObjectHandler + Send + Sync,
    <T as BodyReader>::BodyReader: 'static,
{
    handle_put_object_with_streaming(req, resp, handler, None).await;
}

pub(crate) async fn handle_put_object_with_streaming<T, F, H>(
    req: T,
    resp: &mut F,
    handler: &H,
    streaming_context: Option<(ChunkAuth, &std::sync::Arc<SignedSpool>)>,
) where
    T: VRequest + BodyReader,
    F: VResponse,
    H: PutObjectHandler + Send + Sync,
    <T as BodyReader>::BodyReader: 'static,
{
    if req.method() != "PUT" {
        send_error(
            resp,
            "MethodNotAllowed: the request method is not supported for this resource",
        )
        .await;
        return;
    }

    let url_path = req.url_path();
    let (bucket, object) = match parse_put_object_path(&url_path) {
        Ok((bucket, object)) => (bucket, object),
        Err(()) => {
            send_error(resp, "InvalidArgument: the path must be /bucket/key").await;
            return;
        }
    };

    let declared_sha256 = req.get_header("x-amz-content-sha256");
    let streaming = match chunk_upload(&req, declared_sha256.as_deref(), streaming_context) {
        Ok(streaming) => streaming,
        Err(err) => {
            send_error(resp, err).await;
            return;
        }
    };
    if streaming
        .as_ref()
        .is_some_and(|s| s.length > MAX_SINGLE_PUT_BYTES)
    {
        send_error(resp, "EntityTooLarge: single PUTs are limited to 5 GiB").await;
        return;
    }
    if streaming.is_some() && object.ends_with('/') {
        send_error(
            resp,
            "InvalidRequest: aws-chunked directory markers are not supported",
        )
        .await;
        return;
    }
    let mut opt = PutObjectOption {
        cache_control: req.get_header("cache-control"),
        checksum_algorithm: req
            .get_header("checksum-algorithm")
            .and_then(|v| ChecksumAlgorithm::from_str(&v).ok()),
        checksum_crc32: req.get_header("x-amz-checksum-crc32"),
        checksum_crc32c: req.get_header("x-amz-checksum-crc32c"),
        checksum_crc64nvme: req.get_header("x-amz-checksum-crc64vme"),
        checksum_sha1: req.get_header("x-amz-checksum-sha1"),
        checksum_sha256: req.get_header("x-amz-checksum-sha256"),
        content_disposition: req.get_header("content-disposition"),
        content_encoding: req.get_header("content-encoding"),
        content_language: req.get_header("content-language"),
        content_length: req
            .get_header("content-length")
            .and_then(|v| v.parse::<i64>().map_or(Some(-1), Some)),
        content_md5: req.get_header("content-md5"),
        content_type: req.get_header("content-type"),
        expected_bucket_owner: req.get_header("x-amz-expected-bucket-owner"),
        expires: req.get_header("expires").and_then(|v| {
            chrono::NaiveDateTime::parse_from_str(&v, "%a, %d %b %Y %H:%M:%S GMT")
                .map_or(None, |v| {
                    Some(chrono::DateTime::from_naive_utc_and_offset(v, chrono::Utc))
                })
        }),
        grant_full_control: req.get_header("x-amz-grant-full-control"),
        grant_read: req.get_header("x-amz-grant-read"),
        if_match: req.get_header("if-match"),
        if_none_match: req.get_header("if-none-match"),
        object_lock_legal_hold_status: req
            .get_header("x-amz-object-lock-legal-hold-status")
            .and_then(|v| ObjectLockLegalHoldStatus::from_str(&v).ok()),
        object_lock_mode: req
            .get_header("x-amz-object-lock-mode")
            .and_then(|v| ObjectLockMode::from_str(&v).ok()),
        object_lock_retain_until_date: req
            .get_header("x-amz-object-lock-retain_until_date")
            .and_then(|v| {
                chrono::NaiveDateTime::parse_from_str(&v, "%a, %d %b %Y %H:%M:%S GMT")
                    .map_or(None, |v| {
                        Some(chrono::DateTime::from_naive_utc_and_offset(v, chrono::Utc))
                    })
            }),
        request_payer: req
            .get_header("x-amz-request-payer")
            .and_then(|v| RequestPayer::from_str(&v).ok()),
        storage_class: req.get_header("x-amz-storage-class"),
        write_offset_bytes: req
            .get_header("x-amz-write-offset-bytes")
            .and_then(|v| v.parse::<i64>().ok()),
        metadata: {
            // S3 user metadata travels as `x-amz-meta-<name>`; keep the name
            // without the prefix so HEAD can emit it back unchanged.
            let mut map = std::collections::HashMap::new();
            req.rng_header(|k, v| {
                if let Some(name) = k.strip_prefix("x-amz-meta-") {
                    map.insert(name.to_string(), v.to_string());
                }
                true
            });
            if map.is_empty() {
                None
            } else {
                Some(map)
            }
        },
    };

    let r = match req.get_body_reader().await {
        Ok(val) => val,
        Err(err) => {
            log::error!(
                "{}",
                curvine_core_error::err_msg!("get body reader error: {}", err)
            );
            send_error(resp, "failed to read the request body").await;
            return;
        }
    };
    let checksum = streaming
        .as_ref()
        .and_then(|s| s.trailer.as_ref())
        .map(ChecksumTrailer::response);
    let body: crate::utils::io::PollReaderEnum = if let Some(streaming) = streaming {
        opt.content_length = Some(streaming.length as i64);
        opt.content_encoding = opt.content_encoding.and_then(|value| {
            let encodings = value
                .split(',')
                .map(str::trim)
                .filter(|v| !v.is_empty() && !v.eq_ignore_ascii_case("aws-chunked"))
                .collect::<Vec<_>>();
            (!encodings.is_empty()).then(|| encodings.join(", "))
        });
        Box::new(streaming.reader(r))
    } else {
        let expected_length = match opt.content_length {
            Some(length) if length >= 0 => usize::try_from(length).ok().map(|value| value as u64),
            Some(_) => {
                send_error(
                    resp,
                    "InvalidArgument: content-length must be a non-negative integer",
                )
                .await;
                return;
            }
            None => None,
        };
        let sha256 = declared_sha256.filter(|v| v != "UNSIGNED-PAYLOAD");
        if sha256.is_some() && expected_length.is_none() {
            send_error(
                resp,
                "MissingContentLength: you must provide the content-length header",
            )
            .await;
            return;
        }
        Box::new(crate::utils::verifying_reader::VerifyingReader::new(
            r,
            sha256,
            expected_length,
        ))
    };
    let ret = handler
        .handle(opt, bucket.to_string(), object.to_string(), body)
        .await;
    match ret {
        Ok(etag) => {
            resp.set_header("etag", &etag);
            if let Some((name, value)) = checksum {
                if let Some(value) = value.get() {
                    resp.set_header(name, value);
                }
            }
            resp.set_status(200);
            resp.send_header();
        }
        Err(err) => {
            // A failed `If-Match` / `If-None-Match` is 412, not a server error;
            // clients must be able to tell a lost update from an outage.
            log::warn!("put object failed: {err}");
            send_error(resp, &err).await;
        }
    }
}
pub struct DeleteObjectOption {}

/// OPTIMIZED: No async_trait - zero Box allocation
pub trait DeleteObjectHandler: Send + Sync {
    fn handle(
        &self,
        opt: &DeleteObjectOption,
        object: &str,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
}

// ===== DeleteObjects (Batch) =====
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ObjectIdentifier {
    #[serde(rename = "Key")]
    key: String,
    #[allow(dead_code)]
    #[serde(rename = "VersionId")]
    version_id: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DeleteObjectsRequest {
    #[serde(rename = "Object")]
    objects: Vec<ObjectIdentifier>,
    quiet: Option<bool>,
}

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "PascalCase", rename = "DeleteResult")]
struct DeleteResult {
    #[serde(rename = "@xmlns")]
    xmlns: &'static str,
    #[serde(rename = "Deleted")]
    deleted: Vec<DeletedEntry>,
    #[serde(rename = "Error")]
    errors: Vec<DeleteError>,
}

/// A key that could not be deleted. It is still stored, so it must not be
/// reported under `Deleted`.
#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "PascalCase")]
struct DeleteError {
    key: String,
    code: String,
    message: String,
}

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "PascalCase")]
struct DeletedEntry {
    #[serde(rename = "Key")]
    key: String,
}

/// Handle S3 DeleteObjects (POST ?delete) batch deletion
/// - OPTIMIZED: Generic handler parameter eliminates async_trait Box allocation
pub async fn handle_post_delete_objects<
    T: VRequestPlus,
    F: VResponse,
    H: DeleteObjectHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    // Parse bucket name from URL path
    let url_path = req.url_path();
    let bucket = url_path
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or("");
    if bucket.is_empty() {
        send_error(resp, "InvalidArgument: the bucket name is required").await;
        return;
    }

    // Read XML body
    let body = match req.body().await {
        Ok(b) => b,
        Err(e) => {
            log::error!("DeleteObjects read body error: {e}");
            send_error(resp, "InvalidArgument: failed to read the request body").await;
            return;
        }
    };

    // Parse XML. The body is client-controlled, so decode it with validation
    // rather than fabricating a `&str` from unchecked memory.
    let parsed: Result<DeleteObjectsRequest, _> = match std::str::from_utf8(&body) {
        Ok(xml) => quick_xml::de::from_str(xml),
        Err(e) => {
            log::error!("DeleteObjects body is not valid UTF-8: {e}");
            send_error(resp, "MalformedXML: the request body is not valid UTF-8").await;
            return;
        }
    };
    let req_obj = match parsed {
        Ok(v) => v,
        Err(e) => {
            log::error!("DeleteObjects XML parse error: {e}");
            send_error(
                resp,
                "MalformedXML: the XML you provided could not be parsed",
            )
            .await;
            return;
        }
    };

    // S3 caps one request at 1000 keys and rejects an empty list. Silently
    // deleting part of an oversized batch hid a client-side chunking bug.
    if req_obj.objects.is_empty() || req_obj.objects.len() > 1000 {
        log::warn!(
            "DeleteObjects rejected: {} keys listed",
            req_obj.objects.len()
        );
        send_error(
            resp,
            "MalformedXML: the request must list between 1 and 1000 keys",
        )
        .await;
        return;
    }

    // Execute deletions one by one
    let quiet = req_obj.quiet.unwrap_or(false);
    let mut deleted = Vec::with_capacity(req_obj.objects.len());
    let mut errors = Vec::new();
    let opt = DeleteObjectOption {};
    for obj in req_obj.objects {
        let object_path = format!("{}/{}", bucket, obj.key);
        match handler.handle(&opt, &object_path).await {
            Ok(_) => {
                // Quiet mode reports only the keys that could not be deleted.
                if !quiet {
                    deleted.push(DeletedEntry { key: obj.key });
                }
            }
            Err(err) => {
                // The handler answers Ok for a key that does not exist, as S3
                // does, so an error here means the object is still stored.
                log::warn!("DeleteObjects: delete failed for {}: {}", object_path, err);
                let (code, message) = error_code_and_message(&err);
                errors.push(DeleteError {
                    key: obj.key,
                    code: code.to_string(),
                    message: message.to_string(),
                });
            }
        }
    }

    let result = DeleteResult {
        xmlns: crate::s3::dto::S3_NAMESPACE,
        deleted,
        errors,
    };
    match quick_xml::se::to_string(&result) {
        Ok(xml) => {
            resp.set_header("content-type", "application/xml");
            resp.set_status(200);
            if let Ok(mut w) = resp.get_body_writer().await {
                let _ = w.poll_write(xml.as_bytes()).await;
            }
        }
        Err(e) => {
            log::error!("DeleteObjects XML encode error: {e}");
            send_error(resp, "failed to serialize the delete result").await;
        }
    }
}

/// Handle S3 DELETE Object requests with version and metadata support
///
/// This function processes S3 DeleteObject (DELETE /{bucket}/{key}) requests,
/// providing safe object deletion with proper validation and AWS S3 compatibility.
///
/// ## Features
/// - **Object Existence Check**: Verifies object exists before deletion
/// - **Atomic Deletion**: Ensures object deletion is atomic and consistent
/// - **Metadata Cleanup**: Removes associated metadata and references
/// - **Version Support**: Handles object versioning if enabled
/// - **Error Handling**: Proper S3 error responses for various scenarios
///
/// ## Parameters
/// - `req`: HTTP request containing bucket and object key to delete
/// - `resp`: HTTP response writer for deletion confirmation
/// - `handler`: Backend implementation for object deletion
///
/// ## HTTP Response Codes
/// - `204 No Content`: Object deleted successfully
/// - `404 Not Found`: Object does not exist (S3 returns 204 anyway)
/// - `405 Method Not Allowed`: Non-DELETE request
/// - `500 Internal Server Error`: Backend deletion error
///
/// ## S3 Behavior Note
/// S3 returns 204 even if the object doesn't exist, for security reasons
/// - OPTIMIZED: Generic handler parameter eliminates async_trait Box allocation
pub async fn handle_delete_object<
    T: VRequest,
    F: VResponse,
    H: DeleteObjectHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    let opt = DeleteObjectOption {};
    let url_path = req.url_path();
    if let Err(e) = handler.handle(&opt, url_path.trim_start_matches('/')).await {
        log::info!("delete object handler error: {e}");
        send_error(resp, &e).await;
    } else {
        resp.set_status(204);
        resp.send_header();
    }
}
pub struct MultiUploadObjectCompleteOption {
    pub if_match: Option<String>,
    pub if_none_match: Option<String>,
}

/// Multipart upload handler - uses async_trait for stack safety
///
/// Deep async call chains require heap-allocated futures to prevent stack overflow.
/// This is a necessary trade-off: async_trait boxes futures, but prevents crashes.
/// Part bodies are streamed straight into temp storage, so nothing here
/// buffers a whole part.
#[async_trait::async_trait]
pub trait MultiUploadObjectHandler: Send + Sync {
    async fn handle_create_session(&self, bucket: String, key: String) -> Result<String, String>;

    /// Stages the part body into the configured temp storage.
    ///
    /// `expect` carries the checks the body must satisfy before the part is
    /// visible; leaving it to the handler lets both the local and the Curvine
    /// backend verify while streaming, without buffering the part in memory.
    /// Errors carry the protocol prefix (`NoSuchUpload: ...`) so the caller
    /// can answer the right status, like `handle_complete` does.
    async fn handle_upload_part<R: crate::utils::io::PollRead + Send>(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        part_number: u32,
        body: &mut R,
        expect: crate::utils::temp_storage::StageExpect<'_>,
    ) -> Result<String, String>;

    async fn handle_complete(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        data: Vec<(String, u32)>,
        opts: MultiUploadObjectCompleteOption,
    ) -> Result<String, String>;

    async fn handle_abort(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> Result<(), String>;
}

/// CreateMultipartUpload answer, with the root element and namespace S3
/// sends. Without the struct-level rename quick-xml named the root after the
/// struct, so clients received `<MultipartInitResponse>`.
#[derive(Debug, serde::Serialize)]
#[serde(rename = "InitiateMultipartUploadResult", rename_all = "PascalCase")]
struct InitiateMultipartUploadAnswer<'a> {
    #[serde(rename = "@xmlns")]
    xmlns: &'static str,
    bucket: &'a str,
    key: &'a str,
    upload_id: &'a str,
}

/// CompleteMultipartUpload answer, named and namespaced like S3's; it used to
/// be sent as `<CompleteMultipartUploadResponse>`.
#[derive(Debug, serde::Serialize)]
#[serde(rename = "CompleteMultipartUploadResult", rename_all = "PascalCase")]
struct CompleteMultipartUploadAnswer<'a> {
    #[serde(rename = "@xmlns")]
    xmlns: &'static str,
    location: &'a str,
    bucket: &'a str,
    key: &'a str,
    #[serde(rename = "ETag")]
    etag: &'a str,
}

/// - OPTIMIZED: Generic handler parameter eliminates async_trait Box allocation
pub async fn handle_multipart_create_session<
    T: VRequest,
    F: VResponse,
    H: MultiUploadObjectHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    let raw_path = req.url_path();
    let Some((bucket, key)) = raw_path
        .trim_start_matches('/')
        .split_once('/')
        .filter(|(bucket, key)| !bucket.is_empty() && !key.is_empty())
    else {
        send_error(resp, "InvalidArgument: the path must be /bucket/key").await;
        return;
    };

    match handler
        .handle_create_session(bucket.to_string(), key.to_string())
        .await
    {
        Ok(upload_id) => {
            let r = InitiateMultipartUploadAnswer {
                xmlns: crate::s3::dto::S3_NAMESPACE,
                bucket,
                key,
                upload_id: &upload_id,
            };

            let is_err = match quick_xml::se::to_string(&r) {
                Ok(content) => {
                    resp.set_header("content-type", "application/xml");
                    match resp.get_body_writer().await {
                        Ok(mut w) => {
                            let _ = w.poll_write(content.as_bytes()).await;
                            None
                        }
                        Err(err) => {
                            log::error!("get body writer error {err}");
                            Some(())
                        }
                    }
                }
                Err(err) => {
                    log::error!("xml encode error {err}");
                    Some(())
                }
            };

            if is_err.is_some() {
                send_error(resp, "failed to write the response body").await;
            }
        }
        Err(e) => {
            log::error!("handle create session error: {e}");
            send_error(resp, &e).await;
        }
    }
}

/// - OPTIMIZED: Generic handler parameter eliminates async_trait Box allocation
pub async fn handle_multipart_upload_part<
    T: VRequest + BodyReader + HeaderTaker,
    F: VResponse,
    H: MultiUploadObjectHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    handle_upload_part_with_streaming(req, resp, handler, None).await;
}

pub(crate) async fn handle_upload_part_with_streaming<
    T: VRequest + BodyReader + HeaderTaker,
    F: VResponse,
    H: MultiUploadObjectHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
    streaming_context: Option<(ChunkAuth, &std::sync::Arc<SignedSpool>)>,
) {
    let upload_id = req.get_query("uploadId");
    let part_number = req.get_query("partNumber");

    let upload_id = match upload_id {
        Some(id) => id,
        None => {
            send_error(
                resp,
                "InvalidArgument: the uploadId query parameter is required",
            )
            .await;
            return;
        }
    };
    let part_number = match part_number {
        Some(num) => num,
        None => {
            send_error(
                resp,
                "InvalidArgument: the partNumber query parameter is required",
            )
            .await;
            return;
        }
    };

    let part_number = match parse_part_number(&part_number) {
        Ok(num) => num,
        Err(err) => {
            send_error(resp, err).await;
            return;
        }
    };
    let raw_path = req.url_path();

    let raw = raw_path
        .trim_start_matches('/')
        .splitn(2, '/')
        .collect::<Vec<&str>>();
    if raw.len() != 2 {
        send_error(resp, "InvalidArgument: the path must be /bucket/key").await;
        return;
    }

    use crate::auth::sig_v4::VHeader as _;
    let header = req.take_header();
    let declared_sha256 = header.get_header("x-amz-content-sha256");
    let streaming = match chunk_upload(&header, declared_sha256.as_deref(), streaming_context) {
        Ok(streaming) => streaming,
        Err(err) => {
            send_error(resp, err).await;
            return;
        }
    };
    let length = match &streaming {
        Some(streaming) => validate_part_length(streaming.length),
        None => multipart_part_length(&header),
    };
    let content_length = match length {
        Ok(length) => length,
        Err(err) => {
            send_error(resp, err).await;
            return;
        }
    };
    let expect = crate::utils::temp_storage::StageExpect {
        sha256_hex: if streaming.is_some() {
            None
        } else {
            part_sha256(declared_sha256.as_deref())
        },
        content_length: Some(content_length),
    };

    let mut body_reader = match req.get_body_reader().await {
        Ok(body_reader) => body_reader,
        Err(err) => {
            log::error!("get body reader failed {err}");
            send_error(resp, "failed to read the request body").await;
            return;
        }
    };

    let bucket = raw[0].to_string();
    let key = raw[1].to_string();
    let checksum = streaming
        .as_ref()
        .and_then(|s| s.trailer.as_ref())
        .map(ChecksumTrailer::response);
    let ret = if let Some(streaming) = streaming {
        let mut reader = streaming.reader(body_reader);
        handler
            .handle_upload_part(bucket, key, upload_id, part_number, &mut reader, expect)
            .await
            .map_err(|e| {
                e.strip_prefix("Failed to read from body: ")
                    .map(str::to_owned)
                    .unwrap_or(e)
            })
    } else {
        handler
            .handle_upload_part(
                bucket,
                key,
                upload_id,
                part_number,
                &mut body_reader,
                expect,
            )
            .await
    };

    match ret {
        Ok(etag) => {
            resp.set_header("etag", &etag);
            if let Some((name, value)) = checksum {
                if let Some(value) = value.get() {
                    resp.set_header(name, value);
                }
            }
            resp.send_header();
        }
        Err(err) => send_error(resp, &err).await,
    }
}

struct ChunkUpload {
    auth: ChunkAuth,
    spool: std::sync::Arc<SignedSpool>,
    length: usize,
    trailer: Option<ChecksumTrailer>,
}

impl ChunkUpload {
    fn reader<R: crate::utils::io::PollRead>(self, inner: R) -> SignedChunkReader<R> {
        SignedChunkReader::new(inner, self.auth, self.length, self.trailer, self.spool)
    }
}

/// Select aws-chunked framing after authenticating the header seed. The wire
/// Content-Length is unrelated to the decoded size being staged.
fn chunk_upload<H: crate::auth::sig_v4::VHeader>(
    header: &H,
    declared: Option<&str>,
    context: Option<(ChunkAuth, &std::sync::Arc<SignedSpool>)>,
) -> Result<Option<ChunkUpload>, &'static str> {
    let needs_trailer = match declared {
        Some(SIGNED_CHUNKS) => false,
        Some(SIGNED_TRAILER | UNSIGNED_TRAILER) => true,
        Some(value) if value.starts_with("STREAMING-") => {
            return Err("InvalidArgument: unsupported aws-chunked framing");
        }
        _ => return Ok(None),
    };
    let (auth, spool) =
        context.ok_or("SignatureDoesNotMatch: aws-chunked requires header SigV4 authentication")?;
    if matches!(auth, ChunkAuth::Unsigned) != (declared == Some(UNSIGNED_TRAILER)) {
        return Err("SignatureDoesNotMatch: unexpected aws-chunked authentication mode");
    }
    let trailer = match (needs_trailer, header.get_header("x-amz-trailer")) {
        (true, Some(name)) => Some(ChecksumTrailer::new(&name)?),
        (true, None) => return Err("InvalidRequest: missing x-amz-trailer"),
        (false, Some(_)) => return Err("InvalidRequest: unexpected x-amz-trailer"),
        (false, None) => None,
    };
    let length = header
        .get_header("x-amz-decoded-content-length")
        .ok_or("MissingContentLength: you must provide x-amz-decoded-content-length")?;
    if length.is_empty() || !length.bytes().all(|b| b.is_ascii_digit()) {
        return Err("InvalidArgument: x-amz-decoded-content-length must be a non-negative integer");
    }
    let length = length
        .parse()
        .map_err(|_| "InvalidArgument: x-amz-decoded-content-length is too large")?;
    Ok(Some(ChunkUpload {
        auth,
        spool: spool.clone(),
        length,
        trailer,
    }))
}

// These limits apply to the entire decoded request, not its wire records.
const MAX_SINGLE_PUT_BYTES: usize = 5 << 30;
const MAX_PART_BYTES: usize = 5 << 30;

/// Digest a part body must match, or `None` when the client sent no verifiable
/// hash.
///
/// `UNSIGNED-PAYLOAD` carries no whole-body digest. Comparing that literal
/// string with the computed hash is what used to fail every unsigned part
/// above the in-memory threshold. The streaming framing is rejected earlier,
/// so it never reaches this filter.
fn part_sha256(declared: Option<&str>) -> Option<&str> {
    declared.filter(|value| *value != "UNSIGNED-PAYLOAD")
}

/// Declared part length, or the protocol error the request must answer with.
///
/// A part body is only streamable with a known length: without it the read
/// loop cannot bound the part or report a truncated upload.
fn multipart_part_length<H: crate::auth::sig_v4::VHeader>(
    header: &H,
) -> Result<usize, &'static str> {
    let raw = match header.get_header("content-length") {
        Some(value) => value,
        None => return Err("MissingContentLength: you must provide the content-length header"),
    };
    let length = raw
        .trim()
        .parse::<usize>()
        .map_err(|_| "InvalidArgument: content-length must be a valid integer")?;
    validate_part_length(length)
}

/// Highest part number S3 accepts; parts are numbered from 1.
const MAX_PART_NUMBER: u32 = 10_000;

/// The `partNumber` of UploadPart and UploadPartCopy. S3 numbers parts 1 to
/// 10000 and answers anything else with `InvalidArgument`. Temp storage lists
/// only part files in that range, so a part 0 or 10001 that UploadPart
/// accepted was staged and acknowledged but never listed.
pub(crate) fn parse_part_number(value: &str) -> Result<u32, &'static str> {
    value
        .parse::<u32>()
        .ok()
        .filter(|n| (1..=MAX_PART_NUMBER).contains(n))
        .ok_or("InvalidArgument: partNumber must be an integer from 1 to 10000")
}

fn validate_part_length(length: usize) -> Result<usize, &'static str> {
    if length > MAX_PART_BYTES {
        return Err("InvalidArgument: parts are limited to 5 GiB");
    }
    Ok(length)
}

/// `CompleteMultipartUpload` request body.
///
/// `parts` defaults to empty so a body with no `<Part>` reaches
/// `validate_part_order` (which answers MalformedXML) instead of failing
/// deserialization with a bare 400.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct CompleteMultiPartUploadRequest {
    #[serde(rename = "Part", default)]
    pub parts: Vec<CompletedPart>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct CompletedPart {
    #[serde(rename = "ETag")]
    pub etag: String,
    #[serde(rename = "PartNumber")]
    pub part_number: u32,
}

pub async fn handle_multipart_complete_session<
    T: VRequestPlus,
    F: VResponse,
    H: MultiUploadObjectHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    let raw_path = req.url_path();
    let raw = raw_path
        .trim_start_matches('/')
        .splitn(2, '/')
        .collect::<Vec<&str>>();
    if raw.len() != 2 {
        send_error(resp, "InvalidArgument: the path must be /bucket/key").await;
        return;
    }

    let bucket = raw[0];
    let key = raw[1];
    let upload_id = req.get_query("uploadId");

    if let Some(upload_id) = upload_id {
        match req.body().await {
            Ok(body) => {
                let parsed = match std::str::from_utf8(&body) {
                    Ok(xml) => quick_xml::de::from_str::<CompleteMultiPartUploadRequest>(xml),
                    Err(e) => {
                        log::error!("CompleteMultipartUpload body is not valid UTF-8: {e}");
                        send_error(resp, "MalformedXML: the request body is not valid UTF-8").await;
                        return;
                    }
                };
                match parsed {
                    Ok(upload_request) => {
                        let data = upload_request
                            .parts
                            .iter()
                            .map(|data| (data.etag.clone(), data.part_number))
                            .collect::<Vec<(String, u32)>>();
                        match handler
                            .handle_complete(
                                bucket.to_string(),
                                key.to_string(),
                                upload_id.clone(),
                                data,
                                MultiUploadObjectCompleteOption {
                                    if_match: None,
                                    if_none_match: None,
                                },
                            )
                            .await
                        {
                            Ok(etag) => {
                                let r = CompleteMultipartUploadAnswer {
                                    xmlns: crate::s3::dto::S3_NAMESPACE,
                                    location: "",
                                    bucket,
                                    key,
                                    etag: &etag,
                                };

                                match quick_xml::se::to_string(&r) {
                                    Ok(content) => {
                                        resp.set_header("content-type", "application/xml");
                                        let err = match resp.get_body_writer().await {
                                            Ok(mut w) => {
                                                let _ = w.poll_write(content.as_bytes()).await;
                                                None
                                            }
                                            Err(err) => Some(err),
                                        };

                                        if let Some(err) = err {
                                            log::error!("get body writer error {err}");
                                            send_error(resp, "failed to write the response body")
                                                .await;
                                        }
                                    }
                                    Err(err) => {
                                        log::error!("quick xml encode error {err}");
                                        send_error(
                                            resp,
                                            "failed to serialize the complete response",
                                        )
                                        .await;
                                    }
                                }
                            }
                            Err(e) => {
                                // An unknown upload id is 404 NoSuchUpload, not
                                // a server error; clients retry 500s.
                                log::warn!("handle_complete failed: {e}");
                                send_error(resp, &e).await;
                            }
                        }
                    }
                    Err(_) => {
                        send_error(
                            resp,
                            "MalformedXML: the XML you provided could not be parsed",
                        )
                        .await;
                    }
                }
            }
            Err(err) => {
                log::error!("read body error {err}");
                send_error(resp, "failed to read the request body").await;
            }
        }
    } else {
        send_error(
            resp,
            "InvalidArgument: the uploadId query parameter is required",
        )
        .await;
    }
}

/// Handles `DELETE /{bucket}/{key}?uploadId=...` (AbortMultipartUpload).
///
/// SDKs abort an upload after any part failure, so this must remove the staged
/// parts instead of leaving them behind until manual cleanup.
pub async fn handle_abort_multipart_upload<
    T: VRequest,
    F: VResponse,
    H: MultiUploadObjectHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    let url_path = req.url_path();
    let path = url_path.trim_matches('/');
    let (bucket, key) = match path.split_once('/') {
        Some((b, k)) if !b.is_empty() && !k.is_empty() => (b.to_string(), k.to_string()),
        _ => {
            send_error(resp, "InvalidArgument: the path must be /bucket/key").await;
            return;
        }
    };

    let upload_id = match req.get_query("uploadId") {
        Some(id) if !id.is_empty() => id.as_str().to_string(),
        _ => {
            send_error(
                resp,
                "InvalidArgument: the uploadId query parameter is required",
            )
            .await;
            return;
        }
    };

    match handler.handle_abort(bucket, key, upload_id).await {
        Ok(()) => {
            resp.set_status(204);
            resp.send_header();
        }
        Err(e) => {
            log::warn!("handle_abort failed: {e}");
            send_error(resp, &e).await;
        }
    }
}

/// Legacy generic entry point, superseded by `S3Router::handle_multipart_abort_request`.
///
/// Responds 501 rather than panicking: this crate is built with `panic = "abort"`,
/// so an unimplemented protocol path must never be able to terminate the process.
pub async fn handle_multipart_abort_session<
    T: VRequest,
    F: VResponse,
    H: MultiUploadObjectHandler + Send + Sync,
>(
    _req: T,
    resp: &mut F,
    _handler: &H,
) {
    send_error(
        resp,
        "NotImplemented: this multipart session endpoint is not implemented",
    )
    .await;
}
pub struct CreateBucketOption {
    pub grant_full_control: Option<String>,
    pub grant_read: Option<String>,
    pub grant_read_acp: Option<String>,
    pub grant_write: Option<String>,
    pub grant_write_acp: Option<String>,
    pub object_lock_enabled_for_bucket: Option<bool>,
    pub object_ownership: Option<ObjectOwnership>,
}
pub enum ObjectOwnership {
    BucketOwnerPreferred,
    ObjectWriter,
    BucketOwnerEnforced,
}

impl FromStr for ObjectOwnership {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "BucketOwnerPreferred" => Ok(ObjectOwnership::BucketOwnerPreferred),
            "ObjectWriter" => Ok(ObjectOwnership::ObjectWriter),
            "BucketOwnerEnforced" => Ok(ObjectOwnership::BucketOwnerEnforced),
            _ => Err(Error::Other(s.to_string())),
        }
    }
}
pub struct CreateBucketConfiguration {
    pub bucket: Option<BucketInfo>,
    pub location: Option<LocationInfo>,
    pub location_constraint: Option<BucketLocationConstraint>,
}
pub struct BucketInfo {
    pub data_redundancy: DataRedundancy,
    pub bucket_type: BucketType,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataRedundancy {
    SingleAvailabilityZone,
    SingleLocalZone,
    Unknown(String),
}

impl From<&str> for DataRedundancy {
    fn from(s: &str) -> Self {
        match s {
            "SingleAvailabilityZone" => Self::SingleAvailabilityZone,
            "SingleLocalZone" => Self::SingleLocalZone,
            other => Self::Unknown(other.to_string()),
        }
    }
}

impl Display for DataRedundancy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            match self {
                DataRedundancy::SingleAvailabilityZone => "SingleAvailabilityZone".to_string(),
                DataRedundancy::SingleLocalZone => "SingleLocalZone".to_string(),
                DataRedundancy::Unknown(s) => s.clone(),
            }
            .as_str(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BucketType {
    Directory,
    Unknown(String),
}

impl From<&str> for BucketType {
    fn from(s: &str) -> Self {
        match s {
            "Directory" => Self::Directory,
            other => Self::Unknown(other.to_string()),
        }
    }
}

impl Display for BucketType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            match self {
                Self::Directory => "Directory".to_string(),
                Self::Unknown(s) => s.clone(),
            }
            .as_str(),
        )
    }
}

pub struct LocationInfo {
    pub name: Option<String>,
    pub location_type: LocationType,
}

pub enum LocationType {
    AvailabilityZone,
    LocalZone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BucketLocationConstraint {
    AfSouth1,
    ApEast1,
    ApNortheast1,
    ApNortheast2,
    ApNortheast3,
    ApSouth1,
    ApSouth2,
    ApSoutheast1,
    ApSoutheast2,
    ApSoutheast3,
    ApSoutheast4,
    ApSoutheast5,
    CaCentral1,
    CnNorth1,
    CnNorthwest1,
    Eu,
    EuCentral1,
    EuCentral2,
    EuNorth1,
    EuSouth1,
    EuSouth2,
    EuWest1,
    EuWest2,
    EuWest3,
    IlCentral1,
    MeCentral1,
    MeSouth1,
    SaEast1,
    UsEast2,
    UsGovEast1,
    UsGovWest1,
    UsWest1,
    UsWest2,
    Unknown(String),
}

impl From<&str> for BucketLocationConstraint {
    fn from(s: &str) -> Self {
        match s {
            "af-south-1" => Self::AfSouth1,
            "ap-east-1" => Self::ApEast1,
            "ap-northeast-1" => Self::ApNortheast1,
            "ap-northeast-2" => Self::ApNortheast2,
            "ap-northeast-3" => Self::ApNortheast3,
            "ap-south-1" => Self::ApSouth1,
            "ap-south-2" => Self::ApSouth2,
            "ap-southeast-1" => Self::ApSoutheast1,
            "ap-southeast-2" => Self::ApSoutheast2,
            "ap-southeast-3" => Self::ApSoutheast3,
            "ap-southeast-4" => Self::ApSoutheast4,
            "ap-southeast-5" => Self::ApSoutheast5,
            "ca-central-1" => Self::CaCentral1,
            "cn-north-1" => Self::CnNorth1,
            "cn-northwest-1" => Self::CnNorthwest1,
            "EU" => Self::Eu,
            "eu-central-1" => Self::EuCentral1,
            "eu-central-2" => Self::EuCentral2,
            "eu-north-1" => Self::EuNorth1,
            "eu-south-1" => Self::EuSouth1,
            "eu-south-2" => Self::EuSouth2,
            "eu-west-1" => Self::EuWest1,
            "eu-west-2" => Self::EuWest2,
            "eu-west-3" => Self::EuWest3,
            "il-central-1" => Self::IlCentral1,
            "me-central-1" => Self::MeCentral1,
            "me-south-1" => Self::MeSouth1,
            "sa-east-1" => Self::SaEast1,
            "us-east-2" => Self::UsEast2,
            "us-gov-east-1" => Self::UsGovEast1,
            "us-gov-west-1" => Self::UsGovWest1,
            "us-west-1" => Self::UsWest1,
            "us-west-2" => Self::UsWest2,
            other => Self::Unknown(other.to_string()),
        }
    }
}

impl Display for BucketLocationConstraint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::AfSouth1 => "af-south-1",
            Self::ApEast1 => "ap-east-1",
            Self::ApNortheast1 => "ap-northeast-1",
            Self::ApNortheast2 => "ap-northeast-2",
            Self::ApNortheast3 => "ap-northeast-3",
            Self::ApSouth1 => "ap-south-1",
            Self::ApSouth2 => "ap-south-2",
            Self::ApSoutheast1 => "ap-southeast-1",
            Self::ApSoutheast2 => "ap-southeast-2",
            Self::ApSoutheast3 => "ap-southeast-3",
            Self::ApSoutheast4 => "ap-southeast-4",
            Self::ApSoutheast5 => "ap-southeast-5",
            Self::CaCentral1 => "ca-central-1",
            Self::CnNorth1 => "cn-north-1",
            Self::CnNorthwest1 => "cn-northwest-1",
            Self::Eu => "EU",
            Self::EuCentral1 => "eu-central-1",
            Self::EuCentral2 => "eu-central-2",
            Self::EuNorth1 => "eu-north-1",
            Self::EuSouth1 => "eu-south-1",
            Self::EuSouth2 => "eu-south-2",
            Self::EuWest1 => "eu-west-1",
            Self::EuWest2 => "eu-west-2",
            Self::EuWest3 => "eu-west-3",
            Self::IlCentral1 => "il-central-1",
            Self::MeCentral1 => "me-central-1",
            Self::MeSouth1 => "me-south-1",
            Self::SaEast1 => "sa-east-1",
            Self::UsEast2 => "us-east-2",
            Self::UsGovEast1 => "us-gov-east-1",
            Self::UsGovWest1 => "us-gov-west-1",
            Self::UsWest1 => "us-west-1",
            Self::UsWest2 => "us-west-2",
            Self::Unknown(s) => s,
        })
    }
}

/// OPTIMIZED: No async_trait - zero Box allocation
pub trait CreateBucketHandler: Send + Sync {
    fn handle(
        &self,
        opt: &CreateBucketOption,
        bucket: &str,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
}

/// Handle S3 CREATE Bucket requests with region and configuration support
///
/// This function processes S3 CreateBucket (PUT /{bucket}) requests, providing full
/// AWS S3 compatibility for bucket creation with proper validation and error handling.
///
/// ## Features
/// - **Bucket Validation**: Ensures bucket names follow S3 naming conventions
/// - **Duplicate Detection**: Returns 409 Conflict for existing buckets
/// - **Region Support**: Handles bucket location constraints and region configuration
/// - **Atomic Creation**: Ensures bucket creation is atomic and consistent
/// - **Error Handling**: Proper S3 error responses for various failure scenarios
///
/// ## Parameters
/// - `req`: HTTP request containing bucket name and optional configuration
/// - `resp`: HTTP response writer for creation confirmation
/// - `handler`: Backend implementation for bucket creation
///
/// ## HTTP Response Codes
/// - `200 OK`: Bucket created successfully
/// - `400 Bad Request`: Invalid bucket name or configuration
/// - `409 Conflict`: Bucket already exists
/// - `405 Method Not Allowed`: Non-PUT request
/// - `500 Internal Server Error`: Backend creation error
/// - OPTIMIZED: Generic handler parameter eliminates async_trait Box allocation
pub async fn handle_create_bucket<
    T: VRequest,
    F: VResponse,
    H: CreateBucketHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    if req.method() != "PUT" {
        send_error(
            resp,
            "MethodNotAllowed: the request method is not supported for this resource",
        )
        .await;
        return;
    }

    let opt = CreateBucketOption {
        grant_full_control: req.get_header("x-amz-grant-full-control"),
        grant_read: req.get_header("x-amz-grant-read"),
        grant_read_acp: req.get_header("x-amz-grant-read-acp"),
        grant_write: req.get_header("x-amz-grant-write"),
        grant_write_acp: req.get_header("x-amz-grant-write-acp"),
        object_lock_enabled_for_bucket: req
            .get_header("x-amz-bucket-object-lock-enabled")
            .and_then(|v| {
                if v == "true" {
                    Some(true)
                } else if v == "false" {
                    Some(false)
                } else {
                    None
                }
            }),
        object_ownership: req
            .get_header("x-amz-object-ownership")
            .and_then(|v| v.parse().ok()),
    };
    let url_path = req.url_path();
    let bucket = url_path.trim_matches('/');
    if let Err(e) = validate_bucket_name(bucket) {
        log::info!("create bucket rejected: {e}");
        send_error(resp, &e).await;
        return;
    }
    if let Err(e) = handler.handle(&opt, bucket).await {
        log::info!("create bucket handler error: {e}");
        send_error(resp, &e).await;
    }
}

pub struct DeleteBucketOption {
    pub expected_owner: Option<String>,
}

/// OPTIMIZED: No async_trait - zero Box allocation
pub trait DeleteBucketHandler: Send + Sync {
    fn handle(
        &self,
        opt: &DeleteBucketOption,
        bucket: &str,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
}

/// Handle S3 DELETE Bucket requests with safety validation
///
/// This function processes S3 DeleteBucket (DELETE /{bucket}) requests, providing
/// safe bucket deletion with proper validation and AWS S3 compatibility.
///
/// ## Features
/// - **Empty Bucket Validation**: Ensures bucket is empty before deletion
/// - **Existence Check**: Verifies bucket exists before attempting deletion
/// - **Atomic Deletion**: Ensures bucket deletion is atomic and consistent
/// - **Safety Measures**: Prevents accidental deletion of non-empty buckets
/// - **Error Handling**: Proper S3 error responses for various failure scenarios
///
/// ## Parameters
/// - `req`: HTTP request containing bucket name to delete
/// - `resp`: HTTP response writer for deletion confirmation
/// - `handler`: Backend implementation for bucket deletion
///
/// ## HTTP Response Codes
/// - `204 No Content`: Bucket deleted successfully
/// - `404 Not Found`: Bucket does not exist
/// - `409 Conflict`: Bucket is not empty
/// - `405 Method Not Allowed`: Non-DELETE request
/// - `500 Internal Server Error`: Backend deletion error
/// - OPTIMIZED: Generic handler parameter eliminates async_trait Box allocation
pub async fn handle_delete_bucket<
    T: VRequest,
    F: VResponse,
    H: DeleteBucketHandler + Send + Sync,
>(
    req: T,
    resp: &mut F,
    handler: &H,
) {
    if req.method() != "DELETE" {
        send_error(
            resp,
            "MethodNotAllowed: the request method is not supported for this resource",
        )
        .await;
        return;
    }
    let opt = DeleteBucketOption {
        expected_owner: req.get_header("x-amz-expected-bucket-owner"),
    };
    let url_path = req.url_path();
    match handler.handle(&opt, url_path.trim_matches('/')).await {
        Ok(_) => {
            resp.set_status(204);
            resp.send_header();
        }
        Err(e) => {
            log::warn!("delete bucket failed: {e}");
            send_error(resp, &e).await;
        }
    }
}

/// Whether `bucket` is a name S3 accepts.
///
/// Without this a one-character bucket was created and answered 200, while the
/// protocol requires `InvalidBucketName` for anything outside 3-63 characters
/// of lower-case letters, digits, dots and hyphens.
fn validate_bucket_name(bucket: &str) -> Result<(), String> {
    let bytes = bucket.as_bytes();
    if !(3..=63).contains(&bytes.len()) {
        return Err("InvalidBucketName: bucket names must be 3-63 characters".to_string());
    }
    let edge = |byte: u8| byte == b'.' || byte == b'-';
    let valid_chars = bytes
        .iter()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || edge(*byte));
    if !valid_chars
        || edge(bytes[0])
        || edge(bytes[bytes.len() - 1])
        || bucket.contains("..")
        || bucket.starts_with("xn--")
        || bucket.parse::<std::net::IpAddr>().is_ok()
    {
        return Err("InvalidBucketName: the specified bucket is not valid".to_string());
    }
    Ok(())
}

/// Check a declared `Content-MD5` against the digest computed while streaming.
///
/// The header is the client's own integrity check: a malformed digest is
/// `InvalidDigest` and a mismatch `BadDigest`. Ignoring it stored a body the
/// client had already rejected.
pub(crate) fn verify_content_md5(declared: Option<&str>, computed_hex: &str) -> Result<(), String> {
    let Some(declared) = declared else {
        return Ok(());
    };
    use base64::Engine;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(declared.trim())
        .map_err(|_| "InvalidDigest: Content-MD5 must be base64 of the MD5 digest".to_string())?;
    if decoded.len() != 16 {
        return Err("InvalidDigest: Content-MD5 must decode to 16 bytes".to_string());
    }
    if hex::encode(decoded) != computed_hex {
        return Err(
            "BadDigest: the Content-MD5 you specified did not match what we received".to_string(),
        );
    }
    Ok(())
}

/// Map a handler error to the HTTP status the S3 protocol requires.
///
/// Handlers report protocol conditions as text; without this the caller could
/// only answer 500, which hid "bucket does not exist" and "bucket not empty"
/// from every S3 client.
pub(crate) fn status_for_error(err: &str) -> u16 {
    if err.starts_with("NoSuchBucket") {
        404
    } else if err.starts_with("BucketNotEmpty")
        || err.starts_with("BucketAlreadyExists")
        || err.starts_with("BucketAlreadyOwnedByYou")
    {
        409
    } else if err.starts_with("NoSuchKey") || err.starts_with("NoSuchUpload") {
        404
    } else if err.starts_with("PreconditionFailed") {
        412
    } else if err.starts_with("InvalidRange") {
        416
    } else if err.starts_with("MissingContentLength") {
        411
    } else if err.starts_with("MethodNotAllowed") {
        405
    } else if err == SPOOL_BUSY {
        503
    } else if err.starts_with("NotImplemented") {
        501
    } else if err.starts_with("InvalidAccessKeyId")
        || err.starts_with("SignatureDoesNotMatch")
        || err.starts_with("AccessDenied")
    {
        403
    } else if err.starts_with("HashMismatch")
        || err.starts_with("ContentLengthMismatch")
        || err.starts_with("InvalidDigest")
        || err.starts_with("BadDigest")
        || err.starts_with("InvalidBucketName")
        || err.starts_with("UnexpectedContent")
        || err.starts_with("MalformedXML")
    {
        400
    } else if err.starts_with("InvalidPart")
        || err.starts_with("EntityTooSmall")
        || err.starts_with("EntityTooLarge")
        || err.starts_with("InvalidArgument")
        || err.starts_with("InvalidRequest")
        || err.starts_with("InvalidRange")
    {
        // `InvalidPartOrder` shares the `InvalidPart` prefix. All of these are
        // request errors; answering 500 would make clients retry a request that
        // can never succeed.
        400
    } else {
        500
    }
}

/// The S3 `Code` and `Message` for a handler error.
///
/// The code is the handler's `Code:` prefix. A server error becomes a generic
/// `InternalError`: its text can carry internal paths and must not be echoed.
/// Preserve the public `NotImplemented` (501) and spool `SlowDown` (503)
/// answers so SDKs can distinguish unsupported requests from retryable limits.
fn error_code_and_message(err: &str) -> (&str, &str) {
    let status = status_for_error(err);
    let internal = status >= 500 && status != 501 && err != SPOOL_BUSY;
    let (code, message) = match err.split_once(':') {
        _ if internal => ("InternalError", "We encountered an internal error."),
        Some((code, message)) => (code, message.trim()),
        None => (err, ""),
    };
    let code = match code {
        "HashMismatch" => "XAmzContentSHA256Mismatch",
        "ContentLengthMismatch" => "IncompleteBody",
        code => code,
    };
    (code, message)
}

/// S3 XML error body for a handler error, so SDKs can read `Error.Code`.
pub(crate) fn error_xml(err: &str, request_id: &str) -> String {
    let (code, message) = error_code_and_message(err);
    let escape = quick_xml::escape::escape;
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{}</Code><Message>{}</Message><RequestId>{request_id}</RequestId></Error>",
        escape(code),
        escape(message)
    )
}

/// Answer a handler error with its protocol status and an S3 XML error body.
async fn send_error<F: VResponse>(resp: &mut F, err: &str) {
    let request_id = crate::utils::s3_utils::generate_request_id();
    let body = error_xml(err, &request_id);
    resp.set_status(status_for_error(err));
    resp.set_header("content-type", "application/xml");
    resp.set_header("x-amz-request-id", &request_id);
    resp.send_header();
    if let Ok(mut writer) = resp.get_body_writer().await {
        let _ = writer.poll_write(body.as_bytes()).await;
    }
}

#[async_trait::async_trait]
impl crate::utils::io::PollRead for tokio::io::BufReader<std::io::Cursor<Vec<u8>>> {
    async fn poll_read(&mut self) -> Result<Option<Vec<u8>>, String> {
        use tokio::io::AsyncReadExt;
        let mut buf = vec![0u8; 64 * 1024];
        match self.read(&mut buf).await {
            Ok(0) => Ok(None),
            Ok(n) => {
                buf.truncate(n);
                Ok(Some(buf))
            }
            Err(e) => Err(e.to_string()),
        }
    }
}

#[async_trait::async_trait]
impl crate::utils::io::PollRead for tokio::fs::File {
    async fn poll_read(&mut self) -> Result<Option<Vec<u8>>, String> {
        use tokio::io::AsyncReadExt;
        let mut buf = vec![0u8; 64 * 1024];
        match self.read(&mut buf).await {
            Ok(0) => Ok(None),
            Ok(n) => {
                buf.truncate(n);
                Ok(Some(buf))
            }
            Err(e) => Err(e.to_string()),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::sig_v4::VHeader;
    use std::collections::HashMap;

    /// ListObjects V1/V2 and ListObjectVersions read max-keys through this one
    /// parser, so an unparsable value is rejected by all three.
    #[test]
    fn max_keys_parsing_follows_s3() {
        assert_eq!(parse_max_keys(None), Ok(None));
        assert_eq!(parse_max_keys(Some("0".to_string())), Ok(Some(0)));
        assert_eq!(parse_max_keys(Some("2".to_string())), Ok(Some(2)));
        assert_eq!(parse_max_keys(Some("5000".to_string())), Ok(Some(1000)));
        assert_eq!(
            parse_max_keys(Some("99999999999".to_string())),
            Ok(Some(1000))
        );
        for bad in ["-1", "abc", "", "1.5"] {
            assert_eq!(parse_max_keys(Some(bad.to_string())), Err(()), "{bad}");
        }
    }

    #[test]
    fn versions_url_encoding_keeps_the_path_separator_literal() {
        let mut result = ListObjectVersionsResult {
            xmlns: "http://s3.amazonaws.com/doc/2006-03-01/".to_string(),
            name: "bucket".to_string(),
            prefix: Some("nested/".to_string()),
            key_marker: Some("nested/a".to_string()),
            version_id_marker: None,
            next_key_marker: Some("nested/b".to_string()),
            next_version_id_marker: None,
            max_keys: Some(1000),
            delimiter: Some("/".to_string()),
            encoding_type: Some("url".to_string()),
            is_truncated: false,
            versions: vec![ObjectVersion {
                key: "nested/file".to_string(),
                version_id: "null".to_string(),
                is_latest: true,
                last_modified: "2026-01-01T00:00:00.000Z".to_string(),
                etag: String::new(),
                size: 1,
                storage_class: None,
                owner: None,
            }],
            delete_markers: Vec::new(),
            common_prefixes: vec![CommonPrefix {
                prefix: "nested/".to_string(),
            }],
        };

        encode_versions_result(&mut result);

        // boto3 decodes these fields with quote(safe='/'): an escaped
        // separator would turn "nested/file" into "nested%2Ffile".
        assert_eq!(result.versions[0].key, "nested/file");
        assert_eq!(result.common_prefixes[0].prefix, "nested/");
        assert_eq!(result.prefix.as_deref(), Some("nested/"));
        assert_eq!(result.key_marker.as_deref(), Some("nested/a"));
        assert_eq!(result.next_key_marker.as_deref(), Some("nested/b"));
        assert_eq!(result.delimiter.as_deref(), Some("/"));
    }

    /// The versions handler must feed the object traversal the client's
    /// delimiter/prefix/max-keys and page with `key-marker` as `start-after`.
    #[test]
    fn versions_options_map_onto_the_object_traversal() {
        let opt = ListObjectVersionsOption {
            bucket: "b".into(),
            delimiter: Some("/".into()),
            encoding_type: Some("url".into()),
            key_marker: Some("nested/".into()),
            max_keys: Some(10),
            prefix: Some("nested/".into()),
            version_id_marker: Some("null".into()),
        };
        let mapped = opt.to_list_option();
        assert_eq!(mapped.bucket, "b");
        assert_eq!(mapped.delimiter.as_deref(), Some("/"));
        assert_eq!(mapped.encoding_type.as_deref(), Some("url"));
        assert_eq!(mapped.max_keys, Some(10));
        assert_eq!(mapped.prefix.as_deref(), Some("nested/"));
        assert_eq!(mapped.start_after.as_deref(), Some("nested/"));
        assert_eq!(mapped.continuation_token, None);
    }

    #[tokio::test]
    async fn versions_key_marker_is_decoded_only_by_the_http_query_parser() {
        struct CheckMarker(&'static str);

        impl ListObjectVersionsHandler for CheckMarker {
            async fn handle(
                &self,
                opt: &ListObjectVersionsOption,
                bucket: &str,
            ) -> Result<ListObjectVersionsResult, String> {
                let cursor = opt.to_list_option().start_after;
                assert_eq!(cursor.as_deref(), Some(self.0));
                Ok(ListObjectVersionsResult {
                    xmlns: "http://s3.amazonaws.com/doc/2006-03-01/".into(),
                    name: bucket.into(),
                    prefix: None,
                    key_marker: cursor,
                    version_id_marker: None,
                    next_key_marker: None,
                    next_version_id_marker: None,
                    max_keys: None,
                    delimiter: None,
                    encoding_type: opt.encoding_type.clone(),
                    is_truncated: false,
                    versions: Vec::new(),
                    delete_markers: Vec::new(),
                    common_prefixes: Vec::new(),
                })
            }
        }

        for (query, cursor, echo) in [
            ("encoding-type=url&key-marker=a%2520b", "a%20b", "a%2520b"),
            ("encoding-type=url&key-marker=a%20b", "a b", "a%20b"),
            ("key-marker=a%2520b", "a%20b", "a%20b"),
        ] {
            let req = crate::http::axum::Request::from(
                axum::http::Request::builder()
                    .uri(format!("/bucket?versions&{query}"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            );
            let mut resp = crate::http::axum::Response::default();
            handle_get_list_object_versions(req, &mut resp, &CheckMarker(cursor)).await;
            let response: axum::response::Response = resp.into();
            assert_eq!(response.status(), 200);
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let xml = std::str::from_utf8(&bytes).unwrap();
            assert!(xml.contains(&format!("<KeyMarker>{echo}</KeyMarker>")));
        }
    }

    /// The multipart answers carry S3's root element and namespace; the root
    /// used to be the name of the Rust struct.
    #[test]
    fn multipart_answers_use_the_s3_root_elements() {
        use crate::s3::dto::S3_NAMESPACE;

        let init = InitiateMultipartUploadAnswer {
            xmlns: S3_NAMESPACE,
            bucket: "b",
            key: "k",
            upload_id: "u1",
        };
        let xml = quick_xml::se::to_string(&init).unwrap();
        let root = format!("<InitiateMultipartUploadResult xmlns=\"{S3_NAMESPACE}\">");
        assert!(xml.starts_with(&root), "{xml}");
        assert!(xml.contains("<UploadId>u1</UploadId>"), "{xml}");

        let done = CompleteMultipartUploadAnswer {
            xmlns: S3_NAMESPACE,
            location: "",
            bucket: "b",
            key: "k",
            etag: "\"e-2\"",
        };
        let xml = quick_xml::se::to_string(&done).unwrap();
        let root = format!("<CompleteMultipartUploadResult xmlns=\"{S3_NAMESPACE}\">");
        assert!(xml.starts_with(&root), "{xml}");
        assert!(xml.contains("<Key>k</Key>"), "{xml}");
    }

    struct OneBucket;

    impl ListBucketHandler for OneBucket {
        async fn handle(&self, _opt: &ListBucketsOption) -> Result<Vec<Bucket>, String> {
            Ok(vec![Bucket {
                name: "b".to_string(),
                creation_date: "2026-11-19T00:00:00.000Z".to_string(),
                bucket_region: String::new(),
            }])
        }
    }

    /// The namespace is an attribute of the root element. The handler used to
    /// set `xmlns="..."` as the value, which came out as an `<xmlns>` element.
    #[tokio::test]
    async fn list_buckets_carries_the_namespace_as_an_attribute() {
        let req = crate::http::axum::Request::from(
            axum::http::Request::builder()
                .uri("/")
                .body(axum::body::Body::empty())
                .unwrap(),
        );
        let mut resp = crate::http::axum::Response::default();
        handle_get_list_buckets(req, &mut resp, &OneBucket).await;
        let response: axum::response::Response = resp.into();
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let xml = String::from_utf8(bytes.to_vec()).unwrap();

        let root = r#"<ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#;
        assert!(xml.starts_with(root), "{xml}");
        assert!(xml.contains("<Name>b</Name>"), "{xml}");
        assert!(!xml.contains("<xmlns>"), "{xml}");
    }

    #[tokio::test]
    async fn xml_responses_set_application_xml_content_type() {
        struct MockMultipart;

        #[async_trait::async_trait]
        impl MultiUploadObjectHandler for MockMultipart {
            async fn handle_create_session(
                &self,
                _bucket: String,
                _key: String,
            ) -> Result<String, String> {
                Ok("upload-1".to_string())
            }

            async fn handle_upload_part<R: crate::utils::io::PollRead + Send>(
                &self,
                _bucket: String,
                _key: String,
                _upload_id: String,
                _part_number: u32,
                _body: &mut R,
                _expect: crate::utils::temp_storage::StageExpect<'_>,
            ) -> Result<String, String> {
                unreachable!("not called")
            }

            async fn handle_complete(
                &self,
                _bucket: String,
                _key: String,
                _upload_id: String,
                _data: Vec<(String, u32)>,
                _opts: MultiUploadObjectCompleteOption,
            ) -> Result<String, String> {
                Ok("\"etag-1\"".to_string())
            }

            async fn handle_abort(
                &self,
                _bucket: String,
                _key: String,
                _upload_id: String,
            ) -> Result<(), String> {
                unreachable!("not called")
            }
        }

        // 1. ListBuckets
        let req = crate::http::axum::Request::from(
            axum::http::Request::builder()
                .uri("/")
                .body(axum::body::Body::empty())
                .unwrap(),
        );
        let mut resp = crate::http::axum::Response::default();
        handle_get_list_buckets(req, &mut resp, &OneBucket).await;
        let response: axum::response::Response = resp.into();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/xml"),
            "ListBuckets must set Content-Type: application/xml"
        );

        // 2. CreateMultipartUpload
        let req = crate::http::axum::Request::from(
            axum::http::Request::builder()
                .method("POST")
                .uri("/b/k?uploads")
                .body(axum::body::Body::empty())
                .unwrap(),
        );
        let mut resp = crate::http::axum::Response::default();
        handle_multipart_create_session(req, &mut resp, &MockMultipart).await;
        let response: axum::response::Response = resp.into();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/xml"),
            "CreateMultipartUpload must set Content-Type: application/xml"
        );

        // 3. CompleteMultipartUpload
        let complete_xml = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag></Part></CompleteMultipartUpload>";
        let req = crate::http::axum::Request::from(
            axum::http::Request::builder()
                .method("POST")
                .uri("/b/k?uploadId=upload-1")
                .body(axum::body::Body::from(complete_xml))
                .unwrap(),
        );
        let mut resp = crate::http::axum::Response::default();
        handle_multipart_complete_session(req, &mut resp, &MockMultipart).await;
        let response: axum::response::Response = resp.into();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/xml"),
            "CompleteMultipartUpload must set Content-Type: application/xml"
        );
    }

    struct Headers(HashMap<String, String>);

    impl VHeader for Headers {
        fn get_header(&self, key: &str) -> Option<String> {
            self.0.get(key).cloned()
        }

        fn set_header(&mut self, key: &str, val: &str) {
            self.0.insert(key.to_string(), val.to_string());
        }

        fn delete_header(&mut self, key: &str) {
            self.0.remove(key);
        }

        fn rng_header(&self, mut cb: impl FnMut(&str, &str) -> bool) {
            for (key, value) in &self.0 {
                if !cb(key, value) {
                    return;
                }
            }
        }
    }

    fn part_header(length: &str, sha256: Option<&str>) -> Headers {
        let mut map = HashMap::from([("content-length".to_string(), length.to_string())]);
        if let Some(sha256) = sha256 {
            map.insert("x-amz-content-sha256".to_string(), sha256.to_string());
        }
        Headers(map)
    }

    /// The declared length is a client claim: an oversized part must be
    /// refused before anything allocates that much memory.
    #[test]
    fn rejects_an_oversized_part_length() {
        assert_eq!(
            multipart_part_length(&part_header("6GB", None)),
            Err("InvalidArgument: content-length must be a valid integer")
        );
        assert_eq!(
            multipart_part_length(&part_header("5368709121", None)),
            Err("InvalidArgument: parts are limited to 5 GiB")
        );
        assert_eq!(
            multipart_part_length(&part_header("5368709120", None)),
            Ok(MAX_PART_BYTES)
        );
    }

    /// Without a length the part cannot be bounded or checked for truncation.
    #[test]
    fn rejects_a_part_without_content_length() {
        let header = Headers(HashMap::new());
        assert_eq!(
            multipart_part_length(&header),
            Err("MissingContentLength: you must provide the content-length header")
        );
    }

    /// A part body is not staged into memory, so the digest and length are
    /// enforced while writing it. An unsigned part must not be compared with
    /// the literal header text, which used to fail every such part.
    #[tokio::test]
    async fn write_part_stream_verifies_length_and_digest() {
        use crate::utils::temp_storage::{LocalTempStorage, StageExpect, TempStorageConfig};
        use std::io::Cursor;

        let dir = std::env::temp_dir().join(format!("curvine-part-{}", uuid::Uuid::new_v4()));
        let storage = LocalTempStorage::new(TempStorageConfig::new(
            dir.to_str().unwrap().to_string(),
            1024,
            4096,
        ));
        let data = vec![7u8; 8192];
        let digest = {
            use sha2::Digest;
            hex::encode(sha2::Sha256::digest(&data))
        };

        let mut body = tokio::io::BufReader::new(Cursor::new(data.clone()));
        let etag = storage
            .write_part_stream(
                "upload",
                1,
                &mut body,
                StageExpect {
                    sha256_hex: Some(&digest),
                    content_length: Some(data.len()),
                },
            )
            .await
            .expect("a verified part must be staged");
        assert!(etag.starts_with('"') && etag.ends_with('"'));

        // Unsigned payload: length only.
        let mut body = tokio::io::BufReader::new(Cursor::new(data.clone()));
        storage
            .write_part_stream(
                "upload",
                2,
                &mut body,
                StageExpect {
                    sha256_hex: None,
                    content_length: Some(data.len()),
                },
            )
            .await
            .expect("an unsigned part must be accepted");

        // A wrong digest must fail and leave no part behind for Complete.
        let mut body = tokio::io::BufReader::new(Cursor::new(data.clone()));
        let err = storage
            .write_part_stream(
                "upload",
                3,
                &mut body,
                StageExpect {
                    sha256_hex: Some("00"),
                    content_length: Some(data.len()),
                },
            )
            .await
            .expect_err("a wrong digest must be rejected");
        assert!(err.contains("sha256"), "{err}");
        assert!(
            !tokio::fs::try_exists(storage_part_path(&dir, "upload", 3))
                .await
                .unwrap_or(false),
            "a rejected part must not be left for Complete"
        );

        // A short body must not silently produce a truncated part.
        let mut body = tokio::io::BufReader::new(Cursor::new(data[..16].to_vec()));
        let err = storage
            .write_part_stream(
                "upload",
                4,
                &mut body,
                StageExpect {
                    sha256_hex: None,
                    content_length: Some(data.len()),
                },
            )
            .await
            .expect_err("a short body must be rejected");
        assert!(err.contains("length"), "{err}");

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    fn storage_part_path(dir: &std::path::Path, upload_id: &str, part: u32) -> std::path::PathBuf {
        dir.join(upload_id).join(part.to_string())
    }

    #[test]
    fn rejects_unauthenticated_or_unsupported_streaming_framing() {
        let headers = part_header("64", None);
        for framing in [SIGNED_CHUNKS, SIGNED_TRAILER, UNSIGNED_TRAILER] {
            assert!(matches!(
                chunk_upload(&headers, Some(framing), None),
                Err("SignatureDoesNotMatch: aws-chunked requires header SigV4 authentication")
            ));
        }
        assert!(matches!(
            chunk_upload(&headers, Some("STREAMING-OTHER"), None),
            Err("InvalidArgument: unsupported aws-chunked framing")
        ));
        assert!(matches!(
            chunk_upload(
                &headers,
                Some(UNSIGNED_TRAILER),
                Some((ChunkAuth::Unsigned, &SignedSpool::new("", 0)))
            ),
            Err("InvalidRequest: missing x-amz-trailer")
        ));
        assert!(matches!(
            chunk_upload(&headers, Some("UNSIGNED-PAYLOAD"), None),
            Ok(None)
        ));
        assert!(matches!(chunk_upload(&headers, None, None), Ok(None)));
    }

    /// UploadPart and UploadPartCopy share this check: part 0 and parts above
    /// 10000 are rejected before anything is staged.
    #[test]
    fn part_numbers_outside_1_to_10000_are_invalid() {
        for (text, n) in [("1", 1), ("42", 42), ("10000", 10_000)] {
            assert_eq!(parse_part_number(text), Ok(n));
        }
        for bad in ["0", "10001", "4294967296", "-1", "", "1.5", "abc"] {
            let err = parse_part_number(bad).unwrap_err();
            assert!(err.starts_with("InvalidArgument:"), "{bad}: {err}");
            assert_eq!(status_for_error(err), 400, "{bad}");
        }
    }

    /// Complete reports protocol conditions as text; without these mappings an
    /// invalid part list answered 500 and SDKs retried it forever.
    #[test]
    fn multipart_validation_errors_map_to_client_errors() {
        for err in [
            "InvalidPart: part 2 of upload u is not staged",
            "InvalidPartOrder: part numbers must be strictly ascending (got 2 then 1)",
            "EntityTooSmall: part 1 is 10 bytes, below the 5 MiB minimum for a non-final part",
            "InvalidArgument: object keys may not start a segment with .curvine-s3-",
        ] {
            assert_eq!(status_for_error(err), 400, "{err}");
        }
        assert_eq!(
            status_for_error("NoSuchUpload: upload u does not exist"),
            404
        );
        assert_eq!(status_for_error("PreconditionFailed: nope"), 412);
        assert_eq!(status_for_error("Failed to write to destination: io"), 500);
    }

    /// Auth and request-shape failures answer the status the S3 protocol
    /// assigns to their code, not a bare 400/403/500.
    #[test]
    fn auth_and_request_errors_map_to_protocol_statuses() {
        assert_eq!(status_for_error("InvalidAccessKeyId: unknown key"), 403);
        assert_eq!(status_for_error("SignatureDoesNotMatch: bad sig"), 403);
        assert_eq!(status_for_error("AccessDenied: no signature"), 403);
        assert_eq!(
            status_for_error("MissingContentLength: no content-length"),
            411
        );
        assert_eq!(status_for_error("MethodNotAllowed: wrong method"), 405);
        assert_eq!(
            status_for_error("NotImplemented: unsupported endpoint"),
            501
        );
        assert_eq!(status_for_error("InvalidRange: beyond the end"), 416);
        // `CreateBucket` reports a duplicate name as the bare code without a
        // message, and it must still answer 409 instead of falling to 500.
        assert_eq!(status_for_error("BucketAlreadyExists"), 409);
    }

    /// SDKs read `Error.Code` from the body; server errors keep internals out.
    #[test]
    fn errors_render_as_s3_xml() {
        let xml = error_xml("InvalidPartOrder: got 2 then <1>", "R1");
        assert!(xml.contains("<Code>InvalidPartOrder</Code><Message>got 2 then &lt;1&gt;</Message><RequestId>R1</RequestId>"), "{xml}");
        let xml = error_xml("Failed to write /data/secret: io", "R2");
        assert!(
            xml.contains("<Code>InternalError</Code>") && !xml.contains("/data"),
            "{xml}"
        );
        // 501 keeps its code, so SDKs do not retry an unsupported operation.
        let xml = error_xml("NotImplemented: tagging is not supported", "R3");
        assert!(
            xml.contains("<Code>NotImplemented</Code><Message>tagging is not supported</Message>"),
            "{xml}"
        );
        assert_eq!(status_for_error(SPOOL_BUSY), 503);
        let xml = error_xml(SPOOL_BUSY, "R4");
        assert!(xml.contains("<Code>SlowDown</Code>"), "{xml}");
    }

    /// Deletes every key except `self.0`, which fails the way an unreachable
    /// master does, and `read-only`, which is under a read-only mount.
    struct FailOn(&'static str);

    impl DeleteObjectHandler for FailOn {
        async fn handle(&self, _opt: &DeleteObjectOption, object: &str) -> Result<(), String> {
            let key = object.strip_prefix("bucket/");
            if key == Some(self.0) {
                return Err(format!("Failed to delete /data/{object}: io error"));
            }
            if key == Some("read-only") {
                let e = curvine_error::FsError::read_only("/data/bucket/read-only");
                return Err(crate::s3::handlers::fs_error_text(e));
            }
            Ok(())
        }
    }

    /// Runs DeleteObjects for `keys` against `FailOn("locked")` and returns
    /// the response XML.
    async fn delete_result(quiet: bool, keys: &[&str]) -> String {
        let objects: String = keys
            .iter()
            .map(|key| format!("<Object><Key>{key}</Key></Object>"))
            .collect();
        let body = format!("<Delete><Quiet>{quiet}</Quiet>{objects}</Delete>");
        let req = crate::http::axum::Request::from(
            axum::http::Request::builder()
                .method("POST")
                .uri("/bucket?delete")
                .body(axum::body::Body::from(body))
                .unwrap(),
        );
        let mut resp = crate::http::axum::Response::default();
        handle_post_delete_objects(req, &mut resp, &FailOn("locked")).await;
        let response: axum::response::Response = resp.into();
        assert_eq!(response.status(), 200);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    struct OwnedKey;

    impl ListObjectHandler for OwnedKey {
        async fn handle(
            &self,
            _opt: &ListObjectOption,
            _bucket: &str,
        ) -> Result<crate::s3::listing::ListObjectPage, String> {
            // The backend populates an owner for every key regardless of the
            // API version; dropping it for V2 is the HTTP layer's job.
            Ok(crate::s3::listing::ListObjectPage {
                contents: vec![ListObjectContent {
                    key: "file".to_string(),
                    last_modified: None,
                    etag: Some("\"e\"".to_string()),
                    size: 1,
                    storage_class: None,
                    owner: Some(Owner {
                        id: "id".to_string(),
                        display_name: "name".to_string(),
                    }),
                }],
                common_prefixes: Vec::new(),
                is_truncated: false,
                next_continuation_token: None,
                next_marker: None,
            })
        }
    }

    async fn list_xml(query: &str, v2: bool) -> String {
        let suffix = if query.is_empty() {
            String::new()
        } else {
            format!("&{query}")
        };
        let uri = if v2 {
            format!("/bucket?list-type=2{suffix}")
        } else {
            format!("/bucket?{query}")
        };
        let req = crate::http::axum::Request::from(
            axum::http::Request::builder()
                .uri(uri)
                .body(axum::body::Body::empty())
                .unwrap(),
        );
        let mut resp = crate::http::axum::Response::default();
        if v2 {
            handle_get_list_object(req, &mut resp, &OwnedKey).await;
        } else {
            handle_get_list_object_v1(req, &mut resp, &OwnedKey).await;
        }
        let response: axum::response::Response = resp.into();
        assert_eq!(response.status(), 200);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// ListObjectsV2 reports an owner per key only when the client opts in
    /// with fetch-owner=true; ListObjectsV1 always carries one.
    #[tokio::test]
    async fn v2_owner_follows_the_fetch_owner_flag_and_v1_always_reports_one() {
        for query in ["", "fetch-owner=false"] {
            let xml = list_xml(query, true).await;
            assert!(!xml.contains("Owner"), "query={query}: {xml}");
        }
        let xml = list_xml("fetch-owner=true", true).await;
        assert!(xml.contains("<Owner>"), "{xml}");
        assert!(xml.contains("<ID>id</ID>"), "{xml}");

        let xml = list_xml("", false).await;
        assert!(xml.contains("<Owner>"), "{xml}");
    }

    /// A key the handler could not delete is still stored. Listing it under
    /// `Deleted` told the client it was gone.
    #[tokio::test]
    async fn delete_objects_reports_failed_keys_as_errors() {
        let xml = delete_result(false, &["a", "locked"]).await;
        let root = r#"<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#;
        assert!(xml.starts_with(root), "{xml}");
        assert!(xml.contains("<Deleted><Key>a</Key></Deleted>"), "{xml}");
        assert!(!xml.contains("<Deleted><Key>locked</Key>"), "{xml}");
        assert!(
            xml.contains("<Error><Key>locked</Key><Code>InternalError</Code>"),
            "{xml}"
        );
        // Server error text can carry internal paths; it is not echoed.
        assert!(!xml.contains("/data"), "{xml}");
    }

    /// A delete refused by a read-only mount keeps its code for that key, so
    /// the client can tell it from a transient failure and does not retry it.
    #[tokio::test]
    async fn delete_objects_reports_access_denied_per_key() {
        let xml = delete_result(false, &["read-only"]).await;
        let error = "<Error><Key>read-only</Key><Code>AccessDenied</Code>";
        assert!(xml.contains(error), "{xml}");
        // The filesystem error names the internal path; it is not echoed.
        assert!(!xml.contains("/data"), "{xml}");
    }

    #[tokio::test]
    async fn delete_objects_in_quiet_mode_lists_only_errors() {
        let xml = delete_result(true, &["a", "locked"]).await;
        assert!(!xml.contains("<Deleted>"), "{xml}");
        assert!(xml.contains("<Error><Key>locked</Key>"), "{xml}");
    }

    /// This arm is the only place a verification failure becomes the 400 that
    /// #1990 requires; without it a rejected body is reported as 500.
    #[test]
    fn verification_failures_map_to_client_errors() {
        assert_eq!(
            status_for_error("HashMismatch: received aa, expected bb"),
            400
        );
        assert_eq!(
            status_for_error("ContentLengthMismatch: received 5 of 10 bytes (transport: eof)"),
            400
        );
        // A genuine backend failure stays a server error.
        assert_eq!(status_for_error("Failed to write to destination: io"), 500);
    }

    /// A one-character bucket was created and answered 200; S3 requires
    /// InvalidBucketName for anything outside its naming rules.
    #[test]
    fn bucket_names_outside_the_rules_are_rejected() {
        for bad in [
            "a",
            "aa",
            "-abc",
            "abc-",
            ".abc",
            "abc.",
            "a..b",
            "Abc",
            "192.0.2.1",
            "xn--bucket",
        ] {
            assert!(validate_bucket_name(bad).is_err(), "{bad} must be rejected");
        }
        for good in ["abc", "a-b.c", "my-bucket-01", "a1b2c3"] {
            assert!(
                validate_bucket_name(good).is_ok(),
                "{good} must be accepted"
            );
        }
    }

    /// The client's own integrity check must be enforced, not ignored.
    /// An empty query value means "absent" in S3.
    #[test]
    fn empty_query_values_are_treated_as_absent() {
        assert_eq!(non_empty(Some(String::new())), None);
        assert_eq!(non_empty(None), None);
        assert_eq!(non_empty(Some("x".to_string())), Some("x".to_string()));
    }

    /// S3 always writes `<Prefix>`, and echoes an empty `ContinuationToken`
    /// rather than dropping the element. Both were lost when an empty query
    /// value was turned into `None` on the way in.
    #[test]
    fn an_empty_listing_parameter_is_echoed_not_dropped() {
        let result = ListObjectResult {
            name: "bucket".to_string(),
            prefix: String::new(),
            continuation_token: Some(String::new()),
            ..Default::default()
        };
        let xml = quick_xml::se::to_string(&result).expect("serialize listing");

        assert!(
            xml.contains("<Prefix></Prefix>") || xml.contains("<Prefix/>"),
            "{xml}"
        );
        assert!(
            xml.contains("<ContinuationToken></ContinuationToken>")
                || xml.contains("<ContinuationToken/>"),
            "{xml}"
        );
    }

    /// The S3 member is `ID`; a PascalCase `Id` is dropped by SDK parsers.
    #[test]
    fn owner_is_serialized_as_id() {
        let xml = quick_xml::se::to_string(&Owner::default()).expect("serialize owner");
        assert!(xml.contains("<ID>"), "{xml}");
        assert!(!xml.contains("<Id>"), "{xml}");
    }

    #[test]
    fn content_md5_is_verified() {
        use base64::Engine;
        let digest = [0x11u8; 16];
        let declared = base64::engine::general_purpose::STANDARD.encode(digest);
        let computed = hex::encode(digest);

        assert!(verify_content_md5(None, &computed).is_ok());
        assert!(verify_content_md5(Some(&declared), &computed).is_ok());

        assert!(
            verify_content_md5(Some(&declared), &hex::encode([0x22u8; 16]))
                .expect_err("mismatch")
                .starts_with("BadDigest")
        );
        assert!(verify_content_md5(Some("not base64!"), &computed)
            .expect_err("malformed")
            .starts_with("InvalidDigest"));
        assert!(verify_content_md5(
            Some(&base64::engine::general_purpose::STANDARD.encode([0u8; 8])),
            &computed
        )
        .expect_err("short digest")
        .starts_with("InvalidDigest"));
    }

    /// An empty Complete body must reach the validator, not fail to parse.
    #[test]
    fn a_complete_body_without_parts_parses_as_empty() {
        let body = r#"<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></CompleteMultipartUpload>"#;
        let parsed: CompleteMultiPartUploadRequest =
            quick_xml::de::from_str(body).expect("empty parts must parse");
        // The empty list now reaches validate_part_order, whose MalformedXML
        // result is covered by the handler tests.
        assert!(parsed.parts.is_empty());
    }

    /// The trailing slash is part of the key. Trimming it turned `dir/` into a
    /// file named `dir`, which put the directory-marker branch out of reach.
    #[test]
    fn put_path_keeps_the_directory_marker_slash() {
        assert_eq!(
            parse_put_object_path("/bucket/dir/"),
            Ok(("bucket", "dir/"))
        );
        assert_eq!(
            parse_put_object_path("/bucket/dir/file"),
            Ok(("bucket", "dir/file"))
        );
        assert!(parse_put_object_path("/bucket").is_err());
    }

    #[test]
    fn unsigned_parts_carry_no_digest() {
        assert_eq!(part_sha256(Some("UNSIGNED-PAYLOAD")), None);
        assert_eq!(part_sha256(None), None);
        // A real digest is verified, not skipped.
        assert_eq!(part_sha256(Some("abc")), Some("abc"));
    }
}
