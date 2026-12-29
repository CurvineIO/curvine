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

use crate::worker::block::BlockStore;
use crate::worker::handler::ReadContext;
use crate::worker::storage::BlockReadContext;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::worker::storage::PositionalRead;
use crate::worker::{Worker, WorkerMetrics};
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use bytes::BytesMut;
use curvine_config::ClientConf;
use curvine_core_error::ErrorExt;
use curvine_core_error::{err_box, ternary, try_option_mut, CommonResult};
use curvine_error::FsError;
use curvine_error::FsResult;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use curvine_io::IOResult;
use curvine_io::{CacheManager, ReadAheadTask};
use curvine_proto::{BlockReadResponse, DataHeaderProto};
use curvine_rpc::message::{Builder, Message, RequestStatus};
use curvine_runtime::common::{ByteUnit, TimeSpent};
use log::{info, warn};
use std::mem;

pub struct ReadHandler {
    pub(crate) store: BlockStore,
    pub(crate) os_cache: CacheManager,
    pub(crate) context: Option<ReadContext>,
    pub(crate) file: Option<BlockReadContext>,
    pub(crate) last_task: Option<ReadAheadTask>,
    pub(crate) io_slow_us: u64,
    pub(crate) enable_send_file: bool,
    pub(crate) metrics: &'static WorkerMetrics,
}

impl ReadHandler {
    pub const MAX_READ_AHEAD: i64 = ClientConf::MAX_READ_AHEAD;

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

    pub fn open(&mut self, msg: &Message) -> FsResult<Message> {
        let mut context = ReadContext::from_req(msg)?;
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

        let response = BlockReadResponse {
            id: context.block_id,
            len: logical_len,
            path: ternary!(is_short_circuit, Some(path), None),
            storage_type: meta.storage_type().into(),
        };

        let _ = mem::replace(&mut self.file, file);
        let _ = self.context.replace(context);

        self.metrics.read_blocks.with_label_values(&[label]).inc();
        info!("{}", log_msg);

        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn check_context(context: &ReadContext, msg: &Message) -> FsResult<()> {
        if context.req_id != msg.req_id() {
            return err_box!(
                "Request id mismatch, expected {}, actual {}",
                context.req_id,
                msg.req_id()
            );
        }
        Ok(())
    }

    /// Apply the offset a data request may carry.
    fn seek_to_request(file: &mut BlockReadContext, msg: &Message) -> FsResult<()> {
        if msg.header_len() > 0 {
            let header: DataHeaderProto = msg.parse_header()?;
            file.seek_to(header.offset)?;
        }
        Ok(())
    }

    fn record_read(&self, len: usize, used_us: u64) {
        if used_us >= self.io_slow_us {
            let path = self.file.as_ref().map_or("", |file| file.path());
            warn!(
                "Slow read data from disk cost: {}us (threshold={}us), path: {} ",
                used_us, self.io_slow_us, path
            );
        }
        self.metrics.read_bytes.inc_by(len as i64);
        self.metrics.read_time_us.inc_by(used_us as i64);
        self.metrics.read_count.inc();
    }

    pub fn read(&mut self, msg: &Message) -> FsResult<Message> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);

        Self::seek_to_request(file, msg)?;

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

        self.record_read(region.len(), spend.used_us());

        Ok(msg.success_with_data(None, region))
    }

    /// A handle to the block file of the open read session. `None` when there is
    /// none, as for a short-circuit session.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn local_file(&self) -> FsResult<Option<std::fs::File>> {
        match &self.file {
            Some(file) => Ok(file.local_file()?),
            None => Ok(None),
        }
    }

    /// The first half of [`Self::read`], for a caller that reads the file itself.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn plan_read(&mut self, msg: &Message) -> FsResult<PositionalRead> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);

        Self::seek_to_request(file, msg)?;
        let read = file
            .plan_read(context.chunk_size)
            .inspect_err(|e| Self::record_read_error(self.metrics, context.dir_id, e))?;
        // No read-ahead, unlike `read`: shard reads are meant for random access.
        Ok(read)
    }

    /// The second half: `data` is what the planned file read returned.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn finish_read(
        &mut self,
        msg: &Message,
        read: PositionalRead,
        data: IOResult<BytesMut>,
        used_us: u64,
    ) -> FsResult<Message> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);

        let region = match data.and_then(|data| file.finish_read(read, data)) {
            Ok(region) => region,
            Err(e) => {
                Self::record_read_error(self.metrics, context.dir_id, &e);
                if file.checksum_mismatch() {
                    self.store.report_corrupt(context.block_id, file.path());
                }
                return Err(e.into());
            }
        };

        self.record_read(region.len(), used_us);
        self.metrics.compio_read_count.inc();
        self.metrics.compio_read_bytes.inc_by(region.len() as i64);

        Ok(msg.success_with_data(None, region))
    }

    /// The second half for a planned read that the shard sends itself: `spliced`
    /// from the file, or from a buffer that the splice fell back to.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn finish_sent_read(
        &mut self,
        msg: &Message,
        read: PositionalRead,
        used_us: u64,
        spliced: bool,
    ) -> FsResult<()> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);
        Self::check_context(context, msg)?;

        let len = read.response_len();
        file.finish_splice_read(read)
            .inspect_err(|e| Self::record_read_error(self.metrics, context.dir_id, e))?;

        self.record_read(len, used_us);
        self.metrics.compio_read_count.inc();
        self.metrics.compio_read_bytes.inc_by(len as i64);
        if spliced {
            self.metrics.compio_splice_read_count.inc();
        }
        Ok(())
    }

    /// Record that the file of the session could not be read for a linked splice.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn record_file_error(&self, error: &curvine_io::IOError) {
        if let Some(context) = &self.context {
            Self::record_read_error(self.metrics, context.dir_id, error);
        }
    }

    pub fn complete(&mut self, msg: &Message) -> FsResult<Message> {
        let _block_id = match &self.context {
            Some(v) => {
                Self::check_context(v, msg)?;
                v.block_id
            }
            None => -1,
        };

        self.file = None;

        info!("Read block end for req_id {}", msg.req_id());
        Ok(msg.success())
    }

    pub fn handle(&mut self, msg: &Message) -> FsResult<Message> {
        let request_status = msg.request_status();

        match request_status {
            RequestStatus::Open => self.open(msg),

            RequestStatus::Running => self.read(msg),

            RequestStatus::Complete => self.complete(msg),

            _ => err_box!("Unsupported request type"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ReadHandler;

    #[test]
    fn short_circuit_requires_live_physical_coverage() {
        assert!(ReadHandler::can_short_circuit(20, 50));
        assert!(!ReadHandler::can_short_circuit(50, 20));
    }
}
