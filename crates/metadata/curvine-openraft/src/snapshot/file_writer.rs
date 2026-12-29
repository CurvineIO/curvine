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

use std::time::{Duration, UNIX_EPOCH};

use curvine_core_error::err_box;
use curvine_io::LocalFile;
use curvine_runtime::common::Utils;
use flate2::read::ZlibDecoder;

use crate::{LabResult, RaftUtils};

pub struct FileWriter {
    inner: LocalFile,
    chunk_size: usize,
    checksum: u64,
}

impl FileWriter {
    pub fn from_file<T: AsRef<str>>(file: T, chunk_size: usize) -> LabResult<Self> {
        // Overwrite: a retried download reuses the staging path.
        let inner = LocalFile::with_write(file, true)?;

        Ok(Self {
            inner,
            chunk_size,
            checksum: 0,
        })
    }

    pub fn write_chunk(&mut self, chunk: &[u8]) -> LabResult<u64> {
        if chunk.is_empty() {
            return err_box!("Snapshot chunk is empty");
        }

        let mut decoder = ZlibDecoder::new(chunk);
        let decompress_data = RaftUtils::read_limited(&mut decoder, self.chunk_size)?;
        if decompress_data.is_empty() {
            return err_box!(
                "Snapshot chunk decompressed to empty data, compressed_len {}",
                chunk.len()
            );
        }

        self.inner.write_all(&decompress_data)?;
        self.checksum += Utils::crc32(&decompress_data) as u64;

        Ok(self.write_len())
    }

    pub fn complete(&mut self, mtime: u64) -> LabResult<()> {
        // `sync_data` does not persist the restored mtime; `sync_all` does.
        self.restore_mtime(mtime)?;
        self.sync_all()
    }

    fn restore_mtime(&self, mtime: u64) -> LabResult<()> {
        self.inner
            .set_modified(UNIX_EPOCH + Duration::from_millis(mtime))?;
        Ok(())
    }

    pub fn checksum(&self) -> u64 {
        self.checksum
    }

    pub fn sync(&mut self) -> LabResult<()> {
        self.inner.sync_data()?;
        Ok(())
    }

    pub fn sync_all(&mut self) -> LabResult<()> {
        self.inner.sync_all()?;
        Ok(())
    }

    pub fn write_len(&self) -> u64 {
        self.inner.pos() as u64
    }
}

#[cfg(test)]
mod mtime_test {
    use std::fs;

    use curvine_runtime::common::{FileUtils, Utils};

    use super::FileWriter;

    #[test]
    fn complete_makes_the_file_match_the_manifest() {
        let path = Utils::test_file();
        let mut writer = FileWriter::from_file(&path, 64 * 1024).unwrap();

        let recorded = 1_700_000_000_123;
        writer.complete(recorded).unwrap();

        let meta = fs::metadata(&path).unwrap();
        assert_eq!(FileUtils::mtime(&meta).unwrap(), recorded);

        let _ = fs::remove_file(&path);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;

    use curvine_runtime::common::Utils;

    use super::FileWriter;
    use crate::snapshot::FileReader;

    fn test_file() -> String {
        let path = Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            fs::create_dir_all(parent).unwrap();
        }
        path
    }

    #[test]
    fn compressed_chunks_round_trip_and_sync() {
        let src = test_file();
        let data: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
        fs::write(&src, &data).unwrap();

        let dst = test_file();
        let mut reader = FileReader::from_file(&src, 0, 64 * 1024).unwrap();
        let mut writer = FileWriter::from_file(&dst, 64 * 1024).unwrap();
        while reader.has_remaining() {
            let chunk = reader.read_chunk().unwrap();
            writer.write_chunk(&chunk).unwrap();
        }
        writer.sync().unwrap();

        assert_eq!(writer.write_len(), data.len() as u64);
        assert_eq!(writer.checksum(), reader.checksum());
        assert_eq!(fs::read(&dst).unwrap(), data);

        let _ = fs::remove_file(&src);
        let _ = fs::remove_file(&dst);
    }
}
