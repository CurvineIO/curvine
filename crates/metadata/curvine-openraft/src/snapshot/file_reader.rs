// Copyright 2026 OPPO.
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

use bytes::BytesMut;
use curvine_core_error::{err_box, CommonResult};
use curvine_io::LocalFile;
use curvine_rpc::message::MAX_DATE_SIZE;
use curvine_runtime::common::Utils;
use flate2::read::ZlibEncoder;
use flate2::Compression;

use crate::{LabResult, RaftUtils};

pub struct FileReader {
    inner: LocalFile,
    chunk_size: usize,
    checksum: u64,
}

impl FileReader {
    pub fn from_file<T: AsRef<str>>(file: T, offset: u64, chunk_size: usize) -> LabResult<Self> {
        if chunk_size == 0 {
            return err_box!("snapshot chunk size must be greater than zero");
        }
        // A compressed chunk must fit in one rpc data frame.
        if RaftUtils::compress_bound(chunk_size) > MAX_DATE_SIZE as usize {
            return err_box!(
                "snapshot chunk size {} exceeds the transfer limit {}",
                chunk_size,
                MAX_DATE_SIZE
            );
        }

        let inner = LocalFile::with_read(file, offset)?;
        if offset > inner.len() as u64 {
            return err_box!(
                "snapshot read offset {} exceeds file length {}",
                offset,
                inner.len()
            );
        }

        Ok(Self {
            inner,
            checksum: 0,
            chunk_size,
        })
    }

    pub fn read_chunk(&mut self) -> CommonResult<BytesMut> {
        let remaining = self.inner.len() - self.inner.pos();
        if remaining <= 0 {
            return Ok(BytesMut::new());
        }

        let len = self.chunk_size.min(remaining as usize);
        let mut data = BytesMut::zeroed(len);
        self.inner.read_all(&mut data)?;
        self.checksum += Utils::crc32(&data) as u64;

        let mut encoder = ZlibEncoder::new(&data[..], Compression::default());
        let max_len = RaftUtils::compress_bound(len);
        Ok(RaftUtils::read_limited(&mut encoder, max_len)?)
    }

    pub fn checksum(&self) -> u64 {
        self.checksum
    }

    pub fn has_remaining(&self) -> bool {
        self.inner.len() - self.inner.pos() > 0
    }

    pub(crate) fn len(&self) -> i64 {
        self.inner.len()
    }
}
