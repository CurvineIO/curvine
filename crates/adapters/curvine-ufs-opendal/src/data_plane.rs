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

//! Send object bodies through the mount's optional data endpoint.
//!
//! OpenDAL signs and issues every request through one [`HttpFetch`] implementation, which is where
//! a data endpoint can be applied without teaching the S3 backend about CDNs: an object `GET` is
//! rewritten to [`curvine_ufs_api::DataEndpoint`], and everything else — `HEAD`, `LIST`, `PUT`,
//! `DELETE`, multipart — is passed through untouched to the primary endpoint, so a data plane only
//! ever has to serve `GET /<key>`.
//!
//! The response (status, `Content-Range`, body stream) reaches OpenDAL as the data plane sent it,
//! so retries, timeouts and error mapping all keep working, with two exceptions that exist because
//! the data plane is not the object store:
//!
//! * a ranged read must be answered with `206` and exactly the requested range. OpenDAL takes each
//!   chunk at its word and concatenates them, so an endpoint that ignores `Range` would otherwise
//!   return bytes from the wrong offset without any error;
//! * an error names the data-plane URL without its query. On the data plane the query is the
//!   credential (a signed URL, a static token), and the HTTP client reports the full request URL.

use curvine_ufs_api::DataEndpoint;
use futures::stream::{self, Stream};
use http::header::{HeaderName, AUTHORIZATION, HOST, RANGE};
use http::{HeaderMap, Method, Request, Response, StatusCode, Uri};
use opendal::raw::oio::Read;
use opendal::raw::{
    parse_content_length, parse_content_range, parse_header_to_str, BytesRange, HttpBody,
    HttpClient, HttpFetch,
};
use opendal::{Buffer, Error, ErrorKind};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

/// The `HttpFetch` that puts object reads on the data plane.
#[derive(Clone)]
pub(crate) struct DataPlaneHttp {
    inner: HttpClient,
    endpoint: Arc<DataEndpoint>,
    /// What an origin request carries in front of the object key: the base path of the origin
    /// endpoint, then `/<bucket>/` (path-style) or `/` (the bucket lives in the host).
    key_prefix: String,
}

impl DataPlaneHttp {
    pub(crate) fn new(inner: HttpClient, endpoint: DataEndpoint, key_prefix: String) -> Self {
        Self {
            inner,
            endpoint: Arc::new(endpoint),
            key_prefix,
        }
    }

    /// Point an object read at the data endpoint.
    fn rewrite(&self, req: Request<Buffer>) -> opendal::Result<Request<Buffer>> {
        let plane = self
            .endpoint
            .rewrite(&req.uri().to_string(), &self.key_prefix)
            .map_err(|err| refused(format!("data endpoint request failed: {err}")))?;

        let (mut parts, body) = req.into_parts();
        parts.uri = plane
            .url
            .parse::<Uri>()
            .map_err(|err| refused(format!("data endpoint produced an invalid URL: {err}")))?;

        if plane.drop_origin_headers {
            // The request was signed for the primary endpoint. Its `Authorization` and `x-amz-*`
            // headers describe that host and would be forwarded to (and rejected by) the data
            // plane; the data endpoint's own authentication is already in the URL.
            parts.headers.remove(AUTHORIZATION);
            parts.headers.remove(HOST);
            let signed: Vec<HeaderName> = parts
                .headers
                .keys()
                .filter(|name| name.as_str().starts_with("x-amz-"))
                .cloned()
                .collect();
            for name in signed {
                parts.headers.remove(name);
            }
        }

        // Names and values were validated when the mount was parsed.
        for (name, value) in plane.headers {
            parts.headers.insert(name, value);
        }

        Ok(Request::from_parts(parts, body))
    }
}

impl HttpFetch for DataPlaneHttp {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        // Object reads are the only `GET` without a query: listings carry `?list-type=2`,
        // `?prefix=`, `?continuation-token=` and friends, and belong to the control plane.
        if req.method() != Method::GET || req.uri().query().is_some() {
            return self.inner.fetch(req).await;
        }

        let range = requested_range(req.headers())?;
        let req = self.rewrite(req)?;
        let target = without_query(req.uri())?;

        let resp = self
            .inner
            .fetch(req)
            .await
            .map_err(|err| redact(err, &target))?;
        check_range(range, &resp, &target)?;

        let (mut parts, body) = resp.into_parts();
        // The backend attaches this URI to the error it builds from a failed response.
        parts.extensions.insert(target.clone());
        Ok(Response::from_parts(parts, redact_body(body, target)))
    }
}

/// A data-plane failure that no retry can fix.
fn refused(message: String) -> Error {
    Error::new(ErrorKind::Unexpected, message).set_permanent()
}

/// `uri` up to its query: all an error may say about a data-plane request.
fn without_query(uri: &Uri) -> opendal::Result<Uri> {
    let text = uri.to_string();
    let end = text.find('?').unwrap_or(text.len());
    text[..end]
        .parse()
        .map_err(|err| refused(format!("data endpoint produced an invalid URL: {err}")))
}

/// The byte range an object read asks for, if it is not the whole object.
fn requested_range(headers: &HeaderMap) -> opendal::Result<Option<BytesRange>> {
    parse_header_to_str(headers, RANGE)?
        .map(str::parse)
        .transpose()
}

/// Refuse an answer that does not carry the range the read asked for.
///
/// Only a successful answer is checked; the backend turns any other status into an error.
fn check_range(
    range: Option<BytesRange>,
    resp: &Response<HttpBody>,
    target: &Uri,
) -> opendal::Result<()> {
    let Some(range) = range else {
        return Ok(());
    };
    let status = resp.status();
    if !status.is_success() {
        return Ok(());
    }

    let answered = match status {
        StatusCode::PARTIAL_CONTENT => {
            parse_content_range(resp.headers())?.and_then(|content| content.range())
        }
        // `200` is the whole object: the endpoint ignored `Range`.
        _ => None,
    };
    let start = range.offset();
    let expected = range.size();
    let range_matches = answered.as_ref().is_some_and(|got| {
        got.start == start && expected.is_none_or(|size| got.end == start + size)
    });
    // The HTTP client holds the body to `Content-Length`, so the header must agree as well.
    let length_matches = match (parse_content_length(resp.headers())?, expected) {
        (Some(length), Some(size)) => length == size,
        _ => true,
    };
    if range_matches && length_matches {
        return Ok(());
    }

    let answer = match answered {
        Some(got) => format!("bytes {}-{}", got.start, got.end.saturating_sub(1)),
        None => "no usable Content-Range".to_string(),
    };
    Err(refused(format!(
        "data endpoint {target} answered `Range: {}` with {status} ({answer}): a ranged read \
         must be answered with 206 and exactly that range, or the bytes would land at the \
         wrong offset",
        range.to_header()
    )))
}

/// What a failed data-plane request may say.
///
/// The HTTP client reports the URL it requested, query included. Rebuild its error around the URL
/// without the query, keeping the kind, whether it may be retried, and the causes below the
/// client's own error text (which embeds the URL again). An error the client did not produce —
/// a body shorter than its `Content-Length` — has no source and no URL, and passes through.
fn redact(err: Error, target: &Uri) -> Error {
    let Some(client) = std::error::Error::source(&err) else {
        return err;
    };

    let mut message = format!("data endpoint request to {target} failed");
    let mut cause = client.source();
    while let Some(inner) = cause {
        message.push_str(": ");
        message.push_str(&inner.to_string());
        cause = inner.source();
    }
    Error::new(err.kind(), message).with_temporary(err.is_temporary())
}

/// Pass the body through, redacting a failure while it is read.
fn redact_body(body: HttpBody, target: Uri) -> HttpBody {
    let chunks = stream::unfold(Some((body, target)), |state| async move {
        let (mut body, target) = state?;
        match body.read().await {
            Ok(chunk) if chunk.is_empty() => None,
            Ok(chunk) => Some((Ok(chunk), Some((body, target)))),
            Err(err) => Some((Err(redact(err, &target)), None)),
        }
    });
    // The inner body already holds itself to `Content-Length`.
    HttpBody::new(SyncStream(Mutex::new(Box::pin(chunks))), None)
}

/// `HttpBody` wants a `Sync` stream, and a pending body read is only `Send`. A `Mutex` is `Sync`
/// over any `Send` value, and `get_mut` reaches that value without ever locking.
struct SyncStream<S>(Mutex<S>);

impl<S: Stream + Unpin> Stream for SyncStream<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let inner = self
            .get_mut()
            .0
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        Pin::new(inner).poll_next(cx)
    }
}
