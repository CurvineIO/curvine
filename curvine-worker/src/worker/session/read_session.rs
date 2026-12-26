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

use super::ReadContext;
use crate::worker::block::BlockStore;
use crate::worker::storage::BlockReadContext;
use crate::worker::{Worker, WorkerMetrics};
use curvine_core_error::ErrorExt;
use curvine_core_error::{err_box, ternary, try_option_mut, CommonResult};
use curvine_error::{FsError, FsResult};
use curvine_io::{CacheManager, DataSlice, ReadAheadTask};
use curvine_model::StorageType;
use curvine_runtime::common::{ByteUnit, TimeSpent};
use log::{info, warn};
use std::mem;

pub(crate) struct ReadOpenResult {
    pub id: i64,
    pub len: i64,
    pub path: Option<String>,
    pub storage_type: StorageType,
}

pub(crate) struct BlockReadSession {
    store: BlockStore,
    os_cache: CacheManager,
    context: Option<ReadContext>,
    file: Option<BlockReadContext>,
    last_task: Option<ReadAheadTask>,
    io_slow_us: u64,
    enable_send_file: bool,
    metrics: &'static WorkerMetrics,
}

impl BlockReadSession {
    pub const MAX_READ_AHEAD: i64 = 16 * 1024 * 1024;

    fn can_short_circuit(logical_len: i64, physical_len: i64) -> bool {
        physical_len >= logical_len
    }

    fn record_read_error(metrics: &WorkerMetrics, dir_id: u32, e: &impl std::fmt::Display) {
        let dir_id = dir_id.to_string();
        warn!("Read from storage dir {} failed: {}", dir_id, e);
        metrics
            .read_error_count
            .with_label_values(&[dir_id.as_str()])
            .inc();
    }

    pub fn new(store: BlockStore) -> CommonResult<Self> {
        let metrics = Worker::get_metrics()?;
        let conf = Worker::get_conf()?;
        Ok(Self {
            store,
            os_cache: CacheManager::with_place(),
            context: None,
            file: None,
            last_task: None,
            io_slow_us: conf.worker.io_slow_us(),
            enable_send_file: conf.worker.enable_send_file,
            metrics,
        })
    }

    pub fn open(&mut self, mut context: ReadContext) -> FsResult<ReadOpenResult> {
        let conf = Worker::get_conf()?;
        let max_block_size = conf.master.max_block_size;
        let stored = self.store.get_block(context.block_id).map_err(|e| {
            FsError::block_not_found(context.block_id)
                .ctx(format!("worker block store lookup failed: {}", e))
        })?;

        // The Master/client length is the logical boundary. Worker metadata
        // may briefly describe an older physical generation.
        let logical_len = context.len;
        if logical_len < 0 || logical_len > max_block_size {
            return err_box!(
                "Advertised block length {} is outside 0..={}",
                logical_len,
                max_block_size
            );
        }
        if context.off < 0 {
            return err_box!(
                "Invalid read offset: {}, block length: {}",
                context.off,
                logical_len
            );
        }
        if context.off > logical_len {
            return err_box!(
                "The length of the requested data exceeds the maximum length of the block file,             request off {}, file len {}",
                context.off,
                logical_len
            );
        }

        if context.chunk_size <= 0 {
            return err_box!("chunk_size must be greater than 0");
        }

        if context.chunk_size as i64 > Self::MAX_READ_AHEAD {
            return err_box!(
                "chunk_size {} exceeds maximum allowed value {}",
                context.chunk_size,
                Self::MAX_READ_AHEAD
            );
        }

        if context.enable_read_ahead && context.read_ahead_len > Self::MAX_READ_AHEAD {
            return err_box!(
                "The pre-read size exceeds the maximum value allowed by the system.                 The current value is {}. The maximum allowed value is: {}",
                context.read_ahead_len,
                Self::MAX_READ_AHEAD
            );
        }

        // Short-circuit local reads cannot synthesize sparse tails; force the
        // remote path when logical length exceeds physical worker bytes.
        let sc_path = if context.short_circuit {
            self.store
                .short_circuit_by_id(context.block_id)?
                .filter(|(_, _, physical_len)| Self::can_short_circuit(logical_len, *physical_len))
        } else {
            None
        };

        let (meta, is_short_circuit, path, file) = if let Some((meta, path, _)) = sc_path {
            (meta, true, path, None)
        } else {
            // Opening validates the block file (e.g. truncation); record the
            // failure on the worker before returning it to the client.
            let (meta, file) = self
                .store
                .open_reader_by_id(context.block_id, context.off, logical_len)
                .inspect_err(|e| Self::record_read_error(self.metrics, stored.dir_id(), e))?;
            let path = file.path().to_string();
            (meta, false, path, Some(file))
        };
        let label = if is_short_circuit { "local" } else { "remote" };
        context.dir_id = meta.dir_id();

        self.os_cache = CacheManager::new(
            context.enable_read_ahead,
            context.read_ahead_len,
            context.drop_cache_len,
            context.chunk_size as i64,
        );

        let log_msg = format!(
            "Read {}-block start req_id: {}, path: {:?}, chunk_size: {}, read len: {}, read_ahead: {}-{}",
            label,
            context.req_id,
            path,
            context.chunk_size,
            ByteUnit::byte_to_string(context.len as u64),
            self.os_cache.enable,
            self.os_cache.read_ahead_len
        );

        let response = ReadOpenResult {
            id: context.block_id,
            len: logical_len,
            path: ternary!(is_short_circuit, Some(path), None),
            storage_type: meta.storage_type(),
        };

        let _ = mem::replace(&mut self.file, file);
        let _ = self.context.replace(context);

        self.metrics.read_blocks.with_label_values(&[label]).inc();
        info!("{}", log_msg);

        Ok(response)
    }

    fn check_context(context: &ReadContext, req_id: i64) -> FsResult<()> {
        if context.req_id != req_id {
            return err_box!(
                "Request id mismatch, expected {}, actual {}",
                context.req_id,
                req_id
            );
        }
        Ok(())
    }

    pub fn check_open_req_id(&self, req_id: i64) -> FsResult<()> {
        let Some(context) = self.context.as_ref() else {
            return err_box!("The request is not initialized");
        };
        Self::check_context(context, req_id)
    }

    /// Reads up to `max_len` bytes from `offset` for an RDMA push-read request
    /// (with zero-copy sendfile disabled so payload can be placed in an RDMA MR slice).
    pub fn read_rdma_chunk(
        &mut self,
        req_id: i64,
        offset: i64,
        max_len: i32,
    ) -> FsResult<(DataSlice, bool)> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);
        Self::check_context(context, req_id)?;
        if max_len <= 0 {
            return err_box!("Invalid RDMA read length {}", max_len);
        }

        if offset != file.block_pos() {
            file.seek_to(offset)?;
        }

        let read_len = context.chunk_size.min(max_len);
        let spend = TimeSpent::new();
        if let Some(local) = file.as_local_mut() {
            self.last_task = local.read_ahead(&self.os_cache, self.last_task.take());
        }

        let region = match file.read_region(false, read_len) {
            Ok(region) => region,
            Err(e) => {
                Self::record_read_error(self.metrics, context.dir_id, &e);
                if file.checksum_mismatch() {
                    self.store.report_corrupt(context.block_id, file.path());
                }
                return Err(e.into());
            }
        };

        let used = spend.used_us();
        if used >= self.io_slow_us {
            warn!(
                "Slow read data from disk cost: {}us (threshold={}us), path: {} ",
                used,
                self.io_slow_us,
                file.path()
            );
        }
        self.metrics.read_bytes.inc_by(region.len() as i64);
        self.metrics.read_time_us.inc_by(used as i64);
        self.metrics.read_count.inc();

        let is_last = region.is_empty() || file.block_pos() >= context.len;
        Ok((region, is_last))
    }

    /// Resolve the optional seek only after checking for an open remote file.
    pub fn read_chunk(
        &mut self,
        seek_offset: impl FnOnce() -> FsResult<Option<i64>>,
    ) -> FsResult<DataSlice> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);

        if let Some(offset) = seek_offset()? {
            file.seek_to(offset)?;
        }

        let spend = TimeSpent::new();
        if let Some(local) = file.as_local_mut() {
            self.last_task = local.read_ahead(&self.os_cache, self.last_task.take());
        }

        let enable_send_file = self.enable_send_file && file.supports_send_file();
        let region = match file.read_region(enable_send_file, context.chunk_size) {
            Ok(region) => region,
            Err(e) => {
                Self::record_read_error(self.metrics, context.dir_id, &e);
                if file.checksum_mismatch() {
                    self.store.report_corrupt(context.block_id, file.path());
                }
                return Err(e.into());
            }
        };

        let used = spend.used_us();
        if used >= self.io_slow_us {
            warn!(
                "Slow read data from disk cost: {}us (threshold={}us), path: {} ",
                used,
                self.io_slow_us,
                file.path()
            );
        }
        self.metrics.read_bytes.inc_by(region.len() as i64);
        self.metrics.read_time_us.inc_by(used as i64);
        self.metrics.read_count.inc();

        Ok(region)
    }

    pub fn complete(&mut self, req_id: i64) -> FsResult<()> {
        if let Some(context) = &self.context {
            Self::check_context(context, req_id)?;
        }

        self.file = None;

        info!("Read block end for req_id {}", req_id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::BlockReadSession;

    #[test]
    fn short_circuit_requires_live_physical_coverage() {
        assert!(BlockReadSession::can_short_circuit(20, 50));
        assert!(!BlockReadSession::can_short_circuit(50, 20));
    }
}
