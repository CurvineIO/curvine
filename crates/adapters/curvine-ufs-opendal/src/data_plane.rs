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
//! Only the request is rewritten: the response (status, `Content-Range`, body stream) reaches
//! OpenDAL unchanged, so retries, timeouts, range handling and error mapping all keep working.

use curvine_ufs_api::DataEndpoint;
use http::header::{HeaderName, HeaderValue, AUTHORIZATION, HOST};
use http::{Method, Request, Response, Uri};
use opendal::raw::{HttpBody, HttpClient, HttpFetch};
use opendal::{Buffer, Error, ErrorKind};
use std::sync::Arc;

/// The `HttpFetch` that puts object reads on the data plane.
#[derive(Clone)]
pub(crate) struct DataPlaneHttp {
    inner: HttpClient,
    endpoint: Arc<DataEndpoint>,
    /// Bucket to strip from a path-style request; empty when the backend puts it in the host.
    bucket_in_path: String,
}

impl DataPlaneHttp {
    pub(crate) fn new(inner: HttpClient, endpoint: DataEndpoint, bucket_in_path: String) -> Self {
        Self {
            inner,
            endpoint: Arc::new(endpoint),
            bucket_in_path,
        }
    }

    fn rewrite(&self, req: Request<Buffer>) -> opendal::Result<Request<Buffer>> {
        // Object reads are the only `GET` without a query: listings carry `?list-type=2`,
        // `?prefix=`, `?continuation-token=` and friends, and belong to the control plane.
        if req.method() != Method::GET || req.uri().query().is_some() {
            return Ok(req);
        }

        let plane = self
            .endpoint
            .rewrite(&req.uri().to_string(), &self.bucket_in_path)
            .map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("data endpoint request failed: {err}"),
                )
                .set_permanent()
            })?;

        let (mut parts, body) = req.into_parts();
        parts.uri = plane.url.parse::<Uri>().map_err(|err| {
            Error::new(
                ErrorKind::Unexpected,
                format!("data endpoint produced an invalid URL: {err}"),
            )
            .set_permanent()
        })?;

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

        for (name, value) in plane.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("invalid data endpoint header name '{name}': {err}"),
                )
                .set_permanent()
            })?;
            let value = HeaderValue::from_str(&value).map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("invalid data endpoint header value for '{name}': {err}"),
                )
                .set_permanent()
            })?;
            parts.headers.insert(name, value);
        }

        Ok(Request::from_parts(parts, body))
    }
}

impl HttpFetch for DataPlaneHttp {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let req = self.rewrite(req)?;
        self.inner.fetch(req).await
    }
}
