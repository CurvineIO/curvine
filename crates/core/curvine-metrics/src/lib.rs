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

mod rdma;
pub use rdma::{classify_qp_error, RdmaMetrics};

use std::hash::BuildHasherDefault;
use std::sync::Arc;
use std::time::Instant;

use curvine_core_error::CommonResult;
use dashmap::DashMap;
use fxhash::FxHasher;
use once_cell::sync::Lazy;
use prometheus::core::{
    AtomicI64, Collector, GenericCounter, GenericCounterVec, GenericGauge, GenericGaugeVec,
};
use prometheus::{default_registry, Encoder, HistogramOpts, Opts, Registry, TextEncoder};

pub use prometheus::proto::MetricFamily;
pub use prometheus::proto::MetricType as MetricFamilyType;

pub type Counter = GenericCounter<AtomicI64>;
pub type CounterVec = GenericCounterVec<AtomicI64>;
pub type Gauge = GenericGauge<AtomicI64>;
pub type GaugeVec = GenericGaugeVec<AtomicI64>;
pub type FloatGaugeVec = prometheus::GaugeVec;
pub type Histogram = prometheus::Histogram;
pub type HistogramVec = prometheus::HistogramVec;

type MetricsMap = DashMap<String, Metrics, BuildHasherDefault<FxHasher>>;

static METRICS_MAP: Lazy<MetricsMap> = Lazy::new(MetricsMap::default);

#[derive(Clone)]
pub enum Metrics {
    Counter(Counter),
    CounterVec(CounterVec),
    Gauge(Gauge),
    GaugeVec(GaugeVec),
    FloatGaugeVec(FloatGaugeVec),
    Histogram(Histogram),
    HistogramVec(HistogramVec),
}

impl Metrics {
    pub fn boxed(&self) -> Box<dyn Collector> {
        match self {
            Metrics::Counter(v) => Box::new(v.clone()),
            Metrics::CounterVec(v) => Box::new(v.clone()),
            Metrics::Gauge(v) => Box::new(v.clone()),
            Metrics::GaugeVec(v) => Box::new(v.clone()),
            Metrics::FloatGaugeVec(v) => Box::new(v.clone()),
            Metrics::Histogram(v) => Box::new(v.clone()),
            Metrics::HistogramVec(v) => Box::new(v.clone()),
        }
    }

    pub fn get_name(&self) -> &str {
        match self {
            Metrics::Counter(v) => &v.desc()[0].fq_name,
            Metrics::CounterVec(v) => &v.desc()[0].fq_name,
            Metrics::Gauge(v) => &v.desc()[0].fq_name,
            Metrics::GaugeVec(v) => &v.desc()[0].fq_name,
            Metrics::FloatGaugeVec(v) => &v.desc()[0].fq_name,
            Metrics::Histogram(v) => &v.desc()[0].fq_name,
            Metrics::HistogramVec(v) => &v.desc()[0].fq_name,
        }
    }

    fn register(m: Metrics) -> CommonResult<()> {
        let name = m.get_name().to_string();

        if METRICS_MAP.contains_key(&name) {
            return Ok(());
        }

        let res = METRICS_MAP.entry(name.clone()).or_insert(m);

        // Ignore already registered errors as they can happen in concurrent test scenarios.
        match default_registry().register(res.boxed()) {
            Ok(_) => Ok(()),
            Err(e) => {
                let err_msg = format!("{}", e);
                if err_msg.contains("Duplicate") || err_msg.contains("duplicate") {
                    Ok(())
                } else {
                    Err(e.into())
                }
            }
        }
    }

    pub fn new_counter<T: Into<String>>(name: T, help: T) -> CommonResult<Counter> {
        let c = Counter::new(name, help)?;
        Self::register(Self::Counter(c.clone()))?;
        Ok(c)
    }

    pub fn new_counter_vec<T: Into<String>>(
        name: T,
        help: T,
        label_names: &[&str],
    ) -> CommonResult<CounterVec> {
        let c = CounterVec::new(Opts::new(name, help), label_names)?;
        Self::register(Self::CounterVec(c.clone()))?;
        Ok(c)
    }

    pub fn new_gauge<T: Into<String>>(name: T, help: T) -> CommonResult<Gauge> {
        let g = Gauge::new(name, help)?;
        Self::register(Self::Gauge(g.clone()))?;
        Ok(g)
    }

    pub fn new_gauge_vec<T: Into<String>>(
        name: T,
        help: T,
        label_names: &[&str],
    ) -> CommonResult<GaugeVec> {
        let g = GaugeVec::new(Opts::new(name, help), label_names)?;
        Self::register(Self::GaugeVec(g.clone()))?;
        Ok(g)
    }

    pub fn new_float_gauge_vec<T: Into<String>>(
        name: T,
        help: T,
        label_names: &[&str],
    ) -> CommonResult<FloatGaugeVec> {
        let g = FloatGaugeVec::new(Opts::new(name, help), label_names)?;
        Self::register(Self::FloatGaugeVec(g.clone()))?;
        Ok(g)
    }

    pub fn new_histogram<T: Into<String>>(name: T, help: T) -> CommonResult<Histogram> {
        let h = Histogram::with_opts(HistogramOpts::new(name, help))?;
        Self::register(Self::Histogram(h.clone()))?;
        Ok(h)
    }

    pub fn new_histogram_with_buckets<T: Into<String>>(
        name: T,
        help: T,
        buckets: &[f64],
    ) -> CommonResult<Histogram> {
        let mut opts = HistogramOpts::new(name, help);
        opts.buckets = buckets.to_vec();
        let h = Histogram::with_opts(opts)?;
        Self::register(Self::Histogram(h.clone()))?;
        Ok(h)
    }

    pub fn new_histogram_vec<T: Into<String>>(
        name: T,
        help: T,
        label_names: &[&str],
    ) -> CommonResult<HistogramVec> {
        let opts = HistogramOpts::new(name, help).buckets(vec![
            10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0, 10000.0, 50000.0, 100000.0,
        ]);
        let h = HistogramVec::new(opts, label_names)?;
        Self::register(Self::HistogramVec(h.clone()))?;
        Ok(h)
    }

    pub fn new_histogram_vec_with_buckets<T: Into<String>>(
        name: T,
        help: T,
        label_names: &[&str],
        buckets: &[f64],
    ) -> CommonResult<HistogramVec> {
        let mut opts = HistogramOpts::new(name, help);
        opts.buckets = buckets.to_vec();
        let h = HistogramVec::new(opts, label_names)?;
        Self::register(Self::HistogramVec(h.clone()))?;
        Ok(h)
    }

    pub fn text_output() -> CommonResult<String> {
        let mut buffer = Vec::new();
        let encoder = TextEncoder::new();
        let metric_families = default_registry().gather();
        encoder.encode(&metric_families, &mut buffer)?;

        let output = String::from_utf8(buffer.clone())?;
        Ok(output)
    }

    pub fn registry() -> &'static Registry {
        default_registry()
    }

    pub fn get(name: impl AsRef<str>) -> Option<Metrics> {
        METRICS_MAP.get(name.as_ref()).map(|x| x.clone())
    }

    pub fn try_into_counter_vec(self) -> CommonResult<CounterVec> {
        match self {
            Metrics::CounterVec(v) => Ok(v),
            _ => curvine_core_error::err_box!("Not CounterVec"),
        }
    }

    pub fn try_into_gauge_vec(self) -> CommonResult<GaugeVec> {
        match self {
            Metrics::GaugeVec(v) => Ok(v),
            _ => curvine_core_error::err_box!("Not GaugeVec"),
        }
    }

    pub fn try_into_histogram_vec(self) -> CommonResult<HistogramVec> {
        match self {
            Metrics::HistogramVec(v) => Ok(v),
            _ => curvine_core_error::err_box!("Not HistogramVec"),
        }
    }
}

// RAII guard for Counter metrics.
pub struct MetricTimer {
    start: Instant,
    metric: Arc<Counter>,
}

impl MetricTimer {
    pub fn new(metric: Arc<Counter>) -> Self {
        Self {
            start: Instant::now(),
            metric,
        }
    }
}

impl Drop for MetricTimer {
    fn drop(&mut self) {
        self.metric.inc_by(self.start.elapsed().as_micros() as i64);
    }
}

pub struct MetricTimerVec {
    start: Instant,
    metric: Arc<HistogramVec>,
    label_values: Vec<String>,
}

impl MetricTimerVec {
    pub fn new(metric: Arc<HistogramVec>, label_values: Vec<String>) -> Self {
        Self {
            start: Instant::now(),
            metric,
            label_values,
        }
    }
}

impl Drop for MetricTimerVec {
    fn drop(&mut self) {
        let values: Vec<&str> = self.label_values.iter().map(|s| s.as_str()).collect();
        self.metric
            .with_label_values(&values)
            .observe(self.start.elapsed().as_micros() as f64);
    }
}

#[cfg(test)]
mod test {
    use crate::Metrics;

    #[test]
    fn sample() {
        let counter = Metrics::new_counter("m1", "m1").unwrap();
        let counter_vec = Metrics::new_counter_vec("m2", "m2", &["l1"]).unwrap();
        let gauge = Metrics::new_gauge("g1", "g1").unwrap();
        let gauge_vec = Metrics::new_gauge_vec("g2", "g2", &["l2"]).unwrap();
        let histogram = Metrics::new_histogram("h1", "h1").unwrap();
        let histogram_vec = Metrics::new_histogram_vec("h2", "h2", &["l3"]).unwrap();

        counter.inc_by(100);
        counter_vec.with_label_values(&["v1"]).inc();
        gauge.set(1000);
        gauge_vec.with_label_values(&["v2"]).set(2000);
        histogram.observe(1.5);
        histogram_vec.with_label_values(&["v3"]).observe(2.5);

        assert_eq!(counter.get(), 100);
        assert_eq!(gauge.get(), 1000);
        assert_eq!(histogram.get_sample_count(), 1);
        assert_eq!(histogram.get_sample_sum(), 1.5);

        let histogram_instance = histogram_vec.with_label_values(&["v3"]);
        assert_eq!(histogram_instance.get_sample_count(), 1);
        assert_eq!(histogram_instance.get_sample_sum(), 2.5);

        let output = Metrics::text_output().unwrap();
        println!("output = {}", output);

        #[cfg(target_os = "linux")]
        {
            assert!(output.contains("process_threads"));
            assert!(output.contains("process_cpu_seconds_total"));
            assert!(output.contains("process_open_fds"));
            assert!(output.contains("process_resident_memory_bytes"));
        }
    }
}
