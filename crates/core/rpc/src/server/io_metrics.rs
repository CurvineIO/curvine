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

//! Opt-in timing of the stages of a request, and pressure gauges of the Compio
//! shards. Disabled, nothing is registered and no timestamp is taken.

use crate::server::NetworkBackend;
use curvine_core_error::CommonResult;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use curvine_metrics::{Gauge, GaugeVec};
use curvine_metrics::{Histogram, HistogramVec, Metrics};
use once_cell::sync::OnceCell;
use std::time::Instant;

const BUCKETS_US: [f64; 19] = [
    1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1e3, 2.5e3, 5e3, 1e4, 2.5e4, 5e4, 1e5,
    5e5, 1e6, 5e6,
];

struct Registered {
    stages: HistogramVec,
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    read_stages: HistogramVec,
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    connections: GaugeVec,
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    read_ops: GaugeVec,
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    read_bytes: GaugeVec,
}

fn registered() -> Option<&'static Registered> {
    static REGISTERED: OnceCell<Option<Registered>> = OnceCell::new();
    let register = || -> CommonResult<Registered> {
        Ok(Registered {
            stages: Metrics::new_histogram_vec_with_buckets(
                "rpc_stage_duration_us",
                "Time a request spends in a stage, in microseconds",
                &["backend", "stage"],
                &BUCKETS_US,
            )?,
            #[cfg(all(feature = "compio-net", target_os = "linux"))]
            read_stages: Metrics::new_histogram_vec_with_buckets(
                "compio_read_stage_duration_us",
                "Time a shard file read waits for admission and takes, in microseconds",
                &["stage"],
                &BUCKETS_US,
            )?,
            #[cfg(all(feature = "compio-net", target_os = "linux"))]
            connections: Metrics::new_gauge_vec(
                "compio_shard_connections",
                "Connections served by a Compio shard",
                &["shard"],
            )?,
            #[cfg(all(feature = "compio-net", target_os = "linux"))]
            read_ops: Metrics::new_gauge_vec(
                "compio_shard_read_ops",
                "File reads a Compio shard has in flight",
                &["shard"],
            )?,
            #[cfg(all(feature = "compio-net", target_os = "linux"))]
            read_bytes: Metrics::new_gauge_vec(
                "compio_shard_read_bytes",
                "Bytes of a shard's read budget held by reads and unsent responses",
                &["shard"],
            )?,
        })
    };
    // A failure is kept: a second attempt would report success, but its metrics
    // would not be exported.
    REGISTERED
        .get_or_init(|| {
            register()
                .inspect_err(|e| log::warn!("stage metrics are unavailable: {e}"))
                .ok()
        })
        .as_ref()
}

/// Records the time from its creation to its drop, if it holds anything.
pub(crate) struct StageTimer(Option<(Histogram, Instant)>);

impl StageTimer {
    pub(crate) fn start(histogram: Option<&Histogram>) -> Self {
        Self(histogram.map(|histogram| (histogram.clone(), Instant::now())))
    }
}

impl Drop for StageTimer {
    fn drop(&mut self) {
        if let Some((histogram, started)) = self.0.take() {
            histogram.observe(started.elapsed().as_secs_f64() * 1e6);
        }
    }
}

/// The two stages every request has.
#[derive(Clone)]
pub(crate) struct RequestMetrics {
    /// From a received request to its response.
    pub(crate) handler: Histogram,
    /// Sending the response.
    pub(crate) write: Histogram,
}

impl RequestMetrics {
    /// `None` when disabled.
    pub(crate) fn new(enabled: bool, backend: NetworkBackend) -> Option<Self> {
        if !enabled {
            return None;
        }
        let stages = &registered()?.stages;
        let stage = |stage| stages.with_label_values(&[backend.as_str(), stage]);
        Some(Self {
            handler: stage("handler"),
            write: stage("write"),
        })
    }
}

/// What one Compio shard reports about its reads and connections.
#[cfg(all(feature = "compio-net", target_os = "linux"))]
#[derive(Clone)]
pub(crate) struct ShardMetrics {
    pub(crate) connections: Gauge,
    pub(crate) read_ops: Gauge,
    pub(crate) read_bytes: Gauge,
    pub(crate) admission: Histogram,
    pub(crate) io: Histogram,
}

#[cfg(all(feature = "compio-net", target_os = "linux"))]
impl ShardMetrics {
    /// `None` when disabled.
    pub(crate) fn new(enabled: bool, shard: usize) -> Option<Self> {
        if !enabled {
            return None;
        }
        let all = registered()?;
        let shard = shard.to_string();
        Some(Self {
            connections: all.connections.with_label_values(&[&shard]),
            read_ops: all.read_ops.with_label_values(&[&shard]),
            read_bytes: all.read_bytes.with_label_values(&[&shard]),
            admission: all.read_stages.with_label_values(&["admission"]),
            io: all.read_stages.with_label_values(&["io"]),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{registered, RequestMetrics, StageTimer};
    use crate::handler::{HandlerService, TestMessageHandler};
    use crate::message::{Builder, PROTOCOL_USIZE};
    use crate::server::{NetworkBackend, RpcServer, ServerConf};
    use curvine_metrics::Metrics;
    use curvine_net::net::{ConnState, NetUtils};
    use curvine_runtime::runtime::RpcRuntime;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::{Duration, Instant};

    struct Service;

    impl HandlerService for Service {
        type Item = TestMessageHandler;

        fn get_message_handler(&self, _state: Option<ConnState>) -> Self::Item {
            TestMessageHandler
        }
    }

    #[test]
    fn disabled_stage_metrics_take_no_timestamp() {
        assert!(RequestMetrics::new(false, NetworkBackend::Tokio).is_none());
        assert!(StageTimer::start(None).0.is_none());
    }

    #[test]
    fn enabled_stage_metrics_are_exported() {
        // Its own series, so that no other test counts in it.
        let stages = &registered().unwrap().stages;
        let write = stages.with_label_values(&["test", "write"]);

        drop(StageTimer::start(Some(&write)));

        assert_eq!(write.get_sample_count(), 1);
        // Much less than a microsecond, and still counted.
        assert!(write.get_sample_sum() > 0.0);
        let text = Metrics::text_output().unwrap();
        let line = r#"rpc_stage_duration_us_count{backend="test",stage="write"}"#;
        assert!(text.contains(line), "{text}");
    }

    #[test]
    fn a_tokio_connection_records_its_stages() {
        let mut conf = ServerConf::with_hostname("127.0.0.1", NetUtils::hold_available_port());
        conf.io_stage_metrics_enabled = true;
        let addr = format!("127.0.0.1:{}", conf.port);
        let server = RpcServer::new(conf, Service);
        let rt = server.clone_rt();
        let mut listener = server.start();
        rt.block_on(listener.wait_startup()).unwrap();
        let metrics = RequestMetrics::new(true, NetworkBackend::Tokio).unwrap();
        let handled = metrics.handler.get_sample_count();
        let written = metrics.write.get_sample_count();

        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut request = [0; PROTOCOL_USIZE];
        Builder::new_rpc(1)
            .req_id(1)
            .build()
            .encode_protocol(request.as_mut_slice());
        client.write_all(&request).unwrap();
        client.read_exact(&mut [0; PROTOCOL_USIZE]).unwrap();

        // The handler stage is recorded before the response is written.
        assert!(metrics.handler.get_sample_count() > handled);
        let deadline = Instant::now() + Duration::from_secs(10);
        while metrics.write.get_sample_count() == written {
            assert!(Instant::now() < deadline, "the write was never recorded");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}
