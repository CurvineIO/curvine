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

//! Storage state for block I/O. Transports decode requests and build replies;
//! only the session owns the live file, write lease and completion state.

mod read_session;
mod write_session;

pub(crate) use read_session::BlockReadSession;
pub(crate) use write_session::{BlockWriteSession, WriteChunkCmd, WriteOpenResult};

use crate::worker::WorkerMetrics;
use curvine_metrics::Counter;
use curvine_model::ExtendedBlock;

/// Counter handles of the storage directory owning an open block. They are
/// resolved once in `open()` so the data path does not rebuild the `dir_id`
/// label and re-hash it for every written chunk.
pub struct DirWriteMetrics {
    pub(crate) dir_id: u32,
    pub(crate) write_bytes: Counter,
    pub(crate) write_time_us: Counter,
    pub(crate) write_count: Counter,
    pub(crate) slow_write_count: Counter,
}

impl DirWriteMetrics {
    pub fn new(metrics: &WorkerMetrics, dir_id: u32) -> Self {
        let dir_id_label = dir_id.to_string();
        let label = dir_id_label.as_str();
        Self {
            dir_id,
            write_bytes: metrics.write_bytes.with_label_values(&[label]),
            write_time_us: metrics.write_time_us.with_label_values(&[label]),
            write_count: metrics.write_count.with_label_values(&[label]),
            slow_write_count: metrics.slow_write_count.with_label_values(&[label]),
        }
    }
}

impl std::fmt::Debug for DirWriteMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DirWriteMetrics(dir_id={})", self.dir_id)
    }
}

#[derive(Debug)]
pub struct WriteContext {
    pub block: ExtendedBlock,
    pub req_id: i64,
    pub chunk_size: i32,
    pub short_circuit: bool,
    pub off: i64,
    pub block_size: i64,
    pub dir_id: u32,
    pub dir_metrics: Option<DirWriteMetrics>,
}

pub struct ReadContext {
    pub block_id: i64,
    pub chunk_size: i32,
    pub req_id: i64,
    pub short_circuit: bool,
    pub off: i64,
    pub len: i64,
    pub enable_read_ahead: bool,
    pub read_ahead_len: i64,
    pub drop_cache_len: i64,
    pub dir_id: u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::{block::BlockStore, Worker};
    use curvine_config::{ClusterConf, WorkerConf};
    use curvine_core_error::CommonResult;
    use curvine_io::DataSlice;
    use curvine_model::{FileType, StorageType};
    use curvine_runtime::common::Utils;

    fn store() -> CommonResult<BlockStore> {
        let conf = ClusterConf {
            format_worker: true,
            worker: WorkerConf {
                dir_reserved: "0".into(),
                data_dir: vec![format!(
                    "[MEM:1KB]../testing/block-session-{}",
                    Utils::uuid()
                )],
                ..WorkerConf::default()
            },
            ..ClusterConf::default()
        };
        let _worker = Worker::with_conf(conf.clone())?;
        BlockStore::new("test", &conf)
    }

    fn write_context(len: i64) -> WriteContext {
        WriteContext {
            block: ExtendedBlock::new(1, len, StorageType::Mem, FileType::File),
            req_id: 7,
            chunk_size: 8,
            short_circuit: false,
            off: 0,
            block_size: 8,
            dir_id: 0,
            dir_metrics: None,
        }
    }

    #[test]
    fn seek_flush_and_sparse_read_without_rpc() -> CommonResult<()> {
        let store = store()?;
        let mut writer = BlockWriteSession::new(store.clone(), "test".into())?;
        let opened = writer.open(write_context(0))?;
        assert_eq!(opened.id, 1);
        assert!(opened.path.is_none());
        writer.write_chunk(
            7,
            || Ok(WriteChunkCmd::Append),
            &DataSlice::from_str("abcde"),
        )?;
        writer.write_chunk(7, || Ok(WriteChunkCmd::Seek(1)), &DataSlice::Empty)?;
        writer.write_chunk(7, || Ok(WriteChunkCmd::Flush), &DataSlice::from_str("XY"))?;
        writer.complete(true, false, || Ok(write_context(5)))?;

        let mut reader = BlockReadSession::new(store)?;
        let opened = reader.open(ReadContext {
            block_id: 1,
            chunk_size: 8,
            req_id: 8,
            short_circuit: true,
            off: 0,
            len: 8,
            enable_read_ahead: false,
            read_ahead_len: 0,
            drop_cache_len: 0,
            dir_id: 0,
        })?;
        // A logical tail beyond the physical bytes requires a padded remote read.
        assert!(opened.path.is_none());
        assert_eq!(opened.len, 8);
        assert_eq!(reader.read_chunk(|| Ok(None))?.as_slice(), b"aXYde\0\0\0");
        assert!(reader.complete(7).is_err());
        assert_eq!(reader.read_chunk(|| Ok(Some(3)))?.as_slice(), b"de\0\0\0");
        reader.complete(8)?;
        assert!(reader
            .read_chunk(|| panic!("closed reader decoded a seek"))
            .is_err());
        Ok(())
    }

    #[test]
    fn failed_abort_replays_before_decoding_another_request() -> CommonResult<()> {
        let store = store()?;
        let mut writer = BlockWriteSession::new(store.clone(), "test".into())?;
        writer.open(write_context(0))?;
        let err = writer
            .write_chunk(
                8,
                || panic!("wrong request decoded a command"),
                &DataSlice::Empty,
            )
            .unwrap_err();
        assert!(err.to_string().contains("Request id mismatch"));

        store.set_force_transient_abort_failure_for_test(true);
        let err = writer
            .complete(true, false, || Ok(write_context(9)))
            .unwrap_err();
        assert!(err.to_string().contains("Invalid block length"));
        assert!(writer.lease.is_some());
        writer.complete(false, false, || panic!("abort replay decoded a header"))?;
        assert!(writer.lease.is_none());
        assert!(store.get_raw_block_opt(1)?.is_none());
        let err = writer
            .complete(true, false, || panic!("terminal replay decoded a header"))
            .unwrap_err();
        assert!(err.to_string().contains("aborted and cannot be committed"));
        Ok(())
    }
}
