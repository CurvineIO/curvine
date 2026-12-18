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

use crate::cosn::ffi::CosnFile;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Path, Reader, UfsReadSource};
use curvine_io::DataSlice;
use curvine_model::FileStatus;

const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;

pub struct CosnReader {
    pub read_source: UfsReadSource,
    /// Taken out around `spawn_blocking` so the raw handle can cross the thread
    /// boundary; restored before returning to the caller.
    file: Option<CosnFile>,
    path: Path,
    status: FileStatus,
    length: i64,
    pos: i64,
    chunk: DataSlice,
    chunk_size: usize,
}

impl CosnReader {
    pub(crate) fn new(file: CosnFile, path: Path, status: FileStatus) -> Self {
        let length = status.len;
        Self {
            file: Some(file),
            read_source: Default::default(),
            path,
            status,
            length,
            pos: 0,
            chunk: DataSlice::Empty,
            chunk_size: DEFAULT_CHUNK_SIZE,
        }
    }

    async fn read_blocking<T, F>(
        slot: &mut Option<T>,
        source: UfsReadSource,
        read: F,
    ) -> FsResult<Vec<u8>>
    where
        T: Send + 'static,
        F: FnOnce(&T) -> FsResult<Vec<u8>> + Send + 'static,
    {
        let file = slot
            .take()
            .ok_or_else(|| FsError::common("COSN reader handle is missing"))?;
        let (file, result) = tokio::task::spawn_blocking(move || {
            // A cancelled segment can drop the waiter while this read continues.
            let out = read(&file).inspect(|bytes| source.record(bytes.len()));
            (file, out)
        })
        .await
        .map_err(|e| FsError::common(format!("COSN read blocking task failed: {}", e)))?;
        *slot = Some(file);
        result
    }
}

impl Reader for CosnReader {
    fn status(&self) -> &FileStatus {
        &self.status
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn len(&self) -> i64 {
        self.length
    }

    fn chunk_mut(&mut self) -> &mut DataSlice {
        &mut self.chunk
    }

    fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    fn pos(&self) -> i64 {
        self.pos
    }

    fn pos_mut(&mut self) -> &mut i64 {
        &mut self.pos
    }

    async fn read_chunk0(&mut self) -> FsResult<DataSlice> {
        if !self.has_remaining() {
            return Ok(DataSlice::Empty);
        }

        let to_read = (self.remaining() as usize).min(self.chunk_size);
        let offset = self.pos;
        let path = self.path.full_path().to_owned();

        let bytes = Self::read_blocking(&mut self.file, self.read_source, move |file| {
            file.pread_loop(offset, to_read).map_err(|e| {
                // Preserve the original error text; attach the path for context.
                FsError::common(format!("{} ({})", e, path))
            })
        })
        .await?;

        if bytes.is_empty() {
            Ok(DataSlice::Empty)
        } else {
            Ok(DataSlice::Bytes(bytes::Bytes::from(bytes)))
        }
    }

    /// Drop the remainder of the last chunk: `read_chunk0` buffers up to
    /// `chunk_size` (8 MiB by default) and an idle handle would hold it until
    /// close. `pos` already points at the start of the remainder and
    /// `read_chunk0` reads by offset, so the next read refetches from there
    /// without skipping bytes.
    async fn reclaim_idle(&mut self) -> bool {
        if self.chunk.is_empty() {
            return false;
        }
        self.chunk = DataSlice::Empty;
        true
    }

    async fn seek(&mut self, pos: i64) -> FsResult<()> {
        if pos < 0 || pos > self.length {
            return err_box!("Invalid seek position");
        }
        if pos == self.pos {
            return Ok(());
        }

        let to_skip = pos - self.pos;
        if to_skip >= 0 && to_skip <= self.chunk.len() as i64 {
            self.chunk.advance(to_skip as usize);
        } else {
            self.chunk.clear();
        }
        self.pos = pos;
        Ok(())
    }

    async fn complete(&mut self) -> FsResult<()> {
        self.chunk = DataSlice::Empty;
        // Dropping CosnFile closes the stream via Drop.
        self.file.take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_metrics::Metrics;
    use std::sync::mpsc;
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    #[tokio::test]
    async fn counts_completed_cosn_read_after_cancellation() {
        const LIMIT: Duration = Duration::from_secs(5);
        UfsReadSource::init_metrics();
        let bytes = Metrics::get("client_ufs_read_bytes_total")
            .unwrap()
            .try_into_counter_vec()
            .unwrap();
        let backfill = bytes.with_label_values(&["backfill"]);
        let foreground = bytes.with_label_values(&["foreground"]);
        let (bg, fg) = (backfill.get(), foreground.get());

        // The mock file owns the sender. Its drop signals that the detached
        // blocking task has finished, without a live JVM or COSN bucket.
        let (file, dropped) = oneshot::channel::<()>();
        let mut slot = Some(file);
        let (started, ready) = oneshot::channel();
        let (resume, paused) = mpsc::channel();
        tokio::select! {
            result = CosnReader::read_blocking(&mut slot, UfsReadSource::Backfill, move |_| {
                started.send(()).unwrap();
                paused.recv_timeout(LIMIT).unwrap();
                Ok(vec![1, 2, 3])
            }) => panic!("read finished before cancellation: {result:?}"),
            signal = timeout(LIMIT, ready) => signal.unwrap().unwrap(),
        }
        // select! dropped the waiting future while the read was in progress.
        assert!(slot.is_none());
        assert_eq!(backfill.get(), bg);
        resume.send(()).unwrap();
        assert!(timeout(LIMIT, dropped).await.unwrap().is_err());
        assert_eq!(backfill.get(), bg + 3);
        assert_eq!(foreground.get(), fg);

        let mut slot = Some(());
        let data =
            CosnReader::read_blocking(&mut slot, UfsReadSource::Foreground, |_| Ok(vec![4, 5]))
                .await
                .unwrap();
        assert_eq!(data, [4, 5]);
        assert!(slot.is_some());
        assert!(
            CosnReader::read_blocking(&mut slot, UfsReadSource::Backfill, |_| {
                Err(FsError::common("read failed"))
            })
            .await
            .is_err()
        );
        assert!(slot.is_some());
        CosnReader::read_blocking(&mut slot, UfsReadSource::Backfill, |_| Ok(vec![]))
            .await
            .unwrap();
        CosnReader::read_blocking(&mut slot, UfsReadSource::Untracked, |_| Ok(vec![6]))
            .await
            .unwrap();
        assert_eq!(backfill.get(), bg + 3);
        assert_eq!(foreground.get(), fg + 2);
    }
}
