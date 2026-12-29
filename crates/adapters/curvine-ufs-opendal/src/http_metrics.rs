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

use curvine_metrics::{Counter, CounterVec, Histogram, HistogramVec, Metrics};
use http::{Request, Response};
use opendal::layers::HttpClientLayer;
use opendal::raw::{Access, HttpBody, HttpClient, HttpFetch, Operation};
use opendal::{Buffer, Operator};
use std::sync::LazyLock;
use std::time::Instant;

static REQUESTS: LazyLock<CounterVec> = LazyLock::new(|| {
    Metrics::new_counter_vec(
        "ufs_requests_total",
        "OSS and S3 read-side HTTP attempts by operation and response class",
        &["operation", "status"],
    )
    .expect("register UFS request counter")
});

static DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    Metrics::new_histogram_vec_with_buckets(
        "ufs_request_duration_seconds",
        "Seconds from HTTP dispatch to response headers, transport failure or cancellation",
        &["operation"],
        &[
            0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10., 30., 60.,
        ],
    )
    .expect("register UFS request duration")
});

// Bind the finite label combinations once. Request completion and cancellation
// must not acquire MetricVec's lookup locks or allocate label handles.
struct OperationMetrics {
    success: Counter,
    redirect: Counter,
    client_error: Counter,
    server_error: Counter,
    other: Counter,
    transport_error: Counter,
    cancelled: Counter,
    duration: Histogram,
}

impl OperationMetrics {
    fn new(operation: &'static str) -> Self {
        let counter = |status| REQUESTS.with_label_values(&[operation, status]);
        Self {
            success: counter("2xx"),
            redirect: counter("3xx"),
            client_error: counter("4xx"),
            server_error: counter("5xx"),
            other: counter("other"),
            transport_error: counter("transport_error"),
            cancelled: counter("cancelled"),
            duration: DURATION.with_label_values(&[operation]),
        }
    }
}

static GET: LazyLock<OperationMetrics> = LazyLock::new(|| OperationMetrics::new("get"));
static HEAD: LazyLock<OperationMetrics> = LazyLock::new(|| OperationMetrics::new("head"));
static LIST: LazyLock<OperationMetrics> = LazyLock::new(|| OperationMetrics::new("list"));

/// Install once before cloning the operator. Keeping the existing client preserves
/// connection reuse, and each retry or list page crosses this boundary separately.
pub(super) fn instrument(operator: Operator) -> Operator {
    // Register before the first attempt, outside the cancellation/drop path.
    LazyLock::force(&GET);
    LazyLock::force(&HEAD);
    LazyLock::force(&LIST);
    let client = operator.inner().info().http_client();
    operator.layer(HttpClientLayer::new(HttpClient::with(MeteredClient(
        client,
    ))))
}

struct MeteredClient(HttpClient);

struct Attempt {
    duration: &'static Histogram,
    status: &'static Counter,
    started: Instant,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed().as_secs_f64();
        self.status.inc();
        self.duration.observe(elapsed);
    }
}

impl HttpFetch for MeteredClient {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        // Both GetObject and ListObjects use HTTP GET. The service supplies
        // the exact operation even for an unfiltered ListObjects v1 request.
        let metrics: &OperationMetrics = match req.extensions().get::<Operation>() {
            Some(Operation::Read) => &GET,
            Some(Operation::Stat) => &HEAD,
            Some(Operation::List) => &LIST,
            _ => return self.0.fetch(req).await,
        };
        let mut attempt = Attempt {
            duration: &metrics.duration,
            status: &metrics.cancelled,
            started: Instant::now(),
        };
        let result = self.0.fetch(req).await;
        attempt.status = match &result {
            Ok(response) => match response.status().as_u16() / 100 {
                2 => &metrics.success,
                3 => &metrics.redirect,
                4 => &metrics.client_error,
                5 => &metrics.server_error,
                _ => &metrics.other,
            },
            Err(_) => &metrics.transport_error,
        };
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use opendal::layers::RetryLayer;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    #[derive(Default)]
    struct FakeStore {
        retried: AtomicBool,
    }

    impl HttpFetch for FakeStore {
        async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            let mut response = Response::builder();
            let (status, body) = match req.extensions().get::<Operation>().unwrap() {
                Operation::Stat => (404, ""),
                Operation::List if req.uri().query().unwrap().contains("continuation-token=") => (
                    200,
                    "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
                ),
                Operation::List => (
                    200,
                    concat!(
                        "<ListBucketResult><IsTruncated>true</IsTruncated>",
                        "<NextContinuationToken>more</NextContinuationToken></ListBucketResult>"
                    ),
                ),
                Operation::Read if req.uri().path() == "/stall" => {
                    return std::future::pending().await
                }
                Operation::Read if req.uri().path() == "/fail" => {
                    return Err(opendal::Error::new(
                        opendal::ErrorKind::Unexpected,
                        "transport",
                    ))
                }
                Operation::Read if !self.retried.swap(true, Ordering::Relaxed) => (503, ""),
                Operation::Read => {
                    response = response.header("Content-Range", "bytes 0-3/8");
                    (206, "abcd")
                }
                other => panic!("unexpected operation {other:?}"),
            };
            let stream = futures::stream::iter([Ok(Buffer::from(body))]);
            Ok(response
                .status(status)
                .header("Content-Length", body.len())
                .body(HttpBody::new(stream, Some(body.len() as u64)))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn count_http_attempts_including_retries_pages_and_cancellation() {
        let operators = [
            #[cfg(feature = "opendal-s3")]
            Operator::new(
                opendal::services::S3::default()
                    .bucket("bucket")
                    .region("us-east-1")
                    .disable_config_load()
                    .disable_ec2_metadata()
                    .access_key_id("test")
                    .secret_access_key("test"),
            )
            .unwrap()
            .finish(),
            #[cfg(feature = "opendal-oss")]
            Operator::new(
                opendal::services::Oss::default()
                    .bucket("bucket")
                    .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
                    .access_key_id("test")
                    .access_key_secret("test"),
            )
            .unwrap()
            .finish(),
        ];
        let stores = operators.len();
        for op in operators {
            let op = op.layer(HttpClientLayer::new(HttpClient::with(FakeStore::default())));
            let op = instrument(op).layer(
                RetryLayer::new()
                    .with_min_delay(Duration::from_millis(1))
                    .with_max_times(1),
            );
            assert_eq!(
                op.stat("missing").await.unwrap_err().kind(),
                opendal::ErrorKind::NotFound
            );
            assert_eq!(op.read_with("obj").range(0..4).await.unwrap().len(), 4);
            assert!(op.list("dir/").await.unwrap().is_empty());
        }
        let client = MeteredClient(HttpClient::with(FakeStore::default()));
        let request = |path: &'static str| {
            Request::builder()
                .uri(path)
                .extension(Operation::Read)
                .body(Buffer::new())
                .unwrap()
        };
        assert!(client.fetch(request("/fail")).await.is_err());
        assert!(client.fetch(request("/stall")).now_or_never().is_none());

        for (operation, status, count) in [
            ("get", "2xx", stores),
            ("get", "5xx", stores),
            ("get", "transport_error", 1),
            ("get", "cancelled", 1),
            ("list", "2xx", 2 * stores),
            ("head", "4xx", stores),
        ] {
            assert_eq!(
                REQUESTS.with_label_values(&[operation, status]).get(),
                count as i64,
                "{operation}/{status}"
            );
        }
        for (operation, count) in [
            ("get", 2 * stores + 2),
            ("head", stores),
            ("list", 2 * stores),
        ] {
            assert_eq!(
                DURATION.with_label_values(&[operation]).get_sample_count(),
                count as u64,
                "{operation}"
            );
        }
    }
}
