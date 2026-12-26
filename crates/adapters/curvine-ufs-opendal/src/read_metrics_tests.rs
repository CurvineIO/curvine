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

use super::{OpendalReader, ReadPolicy};
use bytes::Bytes;
use curvine_fs_api::{Path, Reader, UfsReadSource};
use curvine_io::DataSlice;
use curvine_metrics::Metrics;
use opendal::raw::{oio, Access, AccessorInfo, OpRead, RpRead};
use opendal::{layers::RetryLayer, Buffer, Error, ErrorKind, Operator};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Debug, Default)]
struct Store {
    requests: Mutex<Vec<(u64, u64)>>,
    prefetched: Arc<Notify>,
}

impl Access for Store {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;

    fn info(&self) -> Arc<AccessorInfo> {
        Arc::new(AccessorInfo::default())
    }

    async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
        let start = args.range().offset();
        let size = args.range().size().unwrap();
        let mut requests = self.requests.lock().unwrap();
        requests.push((start, size));
        if path == "retry" && requests.len() == 1 {
            return Err(Error::new(ErrorKind::Unexpected, "retry").set_temporary());
        }
        let reader = Body {
            data: Bytes::from_static(b"abcdefghijkl")
                .slice(start as usize..(start + size) as usize),
            block: path == "prefetch" && start == 4,
            done: (path == "prefetch" && start == 8).then(|| self.prefetched.clone()),
            fail: path == "fail",
            short: path == "short",
        };
        Ok((RpRead::new(), Box::new(reader)))
    }
}

struct Body {
    data: Bytes,
    block: bool,
    done: Option<Arc<Notify>>,
    fail: bool,
    short: bool,
}

impl oio::Read for Body {
    async fn read(&mut self) -> opendal::Result<Buffer> {
        if self.block {
            return std::future::pending().await;
        }
        if self.data.is_empty() {
            if let Some(done) = self.done.take() {
                done.notify_one();
            }
            return Ok(Buffer::new());
        }
        if self.fail && self.data.len() == 2 {
            return Err(Error::new(ErrorKind::Unexpected, "partial body"));
        }
        let chunk = self.data.split_to(2);
        if self.short {
            self.data.clear();
        }
        Ok(chunk.into())
    }
}

fn reader(store: &Arc<Store>, path: &str, source: UfsReadSource) -> OpendalReader {
    let mut operator = Operator::from_inner(store.clone());
    if path == "retry" {
        operator = operator.layer(RetryLayer::new().with_min_delay(Duration::from_millis(1)));
    }
    OpendalReader {
        read_source: source,
        operator,
        path: Path::from_str("/test").unwrap(),
        object_path: path.into(),
        length: 12,
        pos: 0,
        last_read_end: -1,
        chunk: DataSlice::Empty,
        chunk_size: 4,
        concurrent: if path == "prefetch" { 2 } else { 1 },
        byte_stream: None,
        status: Default::default(),
        read_policy: ReadPolicy::Sequential,
        operation_timeout: Duration::from_secs(5),
    }
}

fn assert_bytes(foreground: usize, backfill: usize) {
    let output = Metrics::text_output().unwrap();
    for (source, count) in [("foreground", foreground), ("backfill", backfill)] {
        let sample = format!(r#"client_ufs_read_bytes_total{{source="{source}"}} {count}"#);
        assert!(
            output.lines().any(|line| line.ends_with(&sample)),
            "{sample}"
        );
    }
}

// This is the only test in this binary that opts in to UFS byte accounting.
#[tokio::test]
async fn count_completed_ranges_before_delivery() {
    use UfsReadSource::{Backfill, Foreground, Untracked};
    UfsReadSource::init_metrics();
    assert_bytes(0, 0);
    let mut data = [0; 4];
    for source in [Foreground, Untracked] {
        let store = Arc::new(Store::default());
        let mut r = reader(&store, "close", source);
        assert_eq!(r.read(&mut data).await.unwrap(), 4);
        assert_eq!(&data[..4], b"abcd");
        r.complete().await.unwrap();
        assert_eq!(*store.requests.lock().unwrap(), [(0, 4)]);
        assert_bytes(4, 0);
    }

    let store = Arc::new(Store::default());
    let mut r = reader(&store, "seek", Backfill);
    assert_eq!(r.read(&mut data).await.unwrap(), 4);
    assert_eq!(&data, b"abcd");
    r.seek(4).await.unwrap();
    assert_bytes(4, 4);
    for (expected, backfill) in [
        (&b"ef"[..], 8),
        (&b"gh"[..], 8),
        (&b"ij"[..], 12),
        (&b"kl"[..], 12),
    ] {
        assert_eq!(r.read(&mut data).await.unwrap(), 2);
        assert_eq!(&data[..2], expected);
        assert_bytes(4, backfill);
    }
    assert_eq!(r.pos(), 12);
    assert_eq!(r.read(&mut data).await.unwrap(), 0);
    assert_eq!(*store.requests.lock().unwrap(), [(0, 4), (4, 4), (8, 4)]);

    let store = Arc::new(Store::default());
    let mut r = reader(&store, "short", Foreground);
    r.seek(4).await.unwrap();
    assert!(r.read(&mut data).await.is_err());
    let mut r = reader(&store, "fail", Backfill);
    assert!(r.read(&mut data).await.is_err());
    assert_bytes(4, 12);

    let store = Arc::new(Store::default());
    let mut r = reader(&store, "retry", Foreground);
    assert_eq!(r.read(&mut data).await.unwrap(), 4);
    assert_eq!(&data, b"abcd");
    assert_eq!(*store.requests.lock().unwrap(), [(0, 4), (0, 4)]);
    assert_bytes(8, 12);

    // The second chunk of the scan cannot finish. The prefetched third chunk
    // completes on the same single-thread runtime before this task resumes, but
    // cannot be delivered.
    let store = Arc::new(Store::default());
    let mut r = reader(&store, "prefetch", Backfill);
    assert_eq!(r.read(&mut data).await.unwrap(), 4);
    assert_eq!(&data, b"abcd");
    tokio::select! {
        result = r.read(&mut data) => panic!("unexpected read result {result:?}"),
        done = tokio::time::timeout(Duration::from_secs(2), store.prefetched.notified()) => done.unwrap(),
    }
    assert_eq!(r.pos(), 4);
    assert_eq!(*store.requests.lock().unwrap(), [(0, 4), (4, 4), (8, 4)]);
    assert_bytes(8, 20);
    // A foreground stream sharing the accessor can progress independently
    // while the first backfill request is still outstanding.
    let mut fg = reader(&store, "close", Foreground);
    assert_eq!(fg.read(&mut data).await.unwrap(), 4);
    assert_eq!(&data, b"abcd");
    assert_bytes(12, 20);
    r.complete().await.unwrap();
    assert_bytes(12, 20);
}
