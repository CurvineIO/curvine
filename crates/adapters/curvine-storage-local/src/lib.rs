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

mod block_meta;
pub use self::block_meta::{is_quarantined_error, BlockMeta, BlockState, QuarantinedBlockError};

mod vfs_dir;
pub use self::vfs_dir::*;

mod dataset;
pub use self::dataset::*;

mod policy;
pub use self::policy::*;

mod dir_list;
pub use self::dir_list::{DirList, StorageRequest};

mod version;
pub use self::version::*;

mod dir_state;
pub use self::dir_state::{DirState, DEFAULT_BLOCK_ALIGN};

mod spdk_meta_store;
pub use self::spdk_meta_store::SpdkMetaStore;

mod meta_store;
pub use self::meta_store::*;

mod layout;
pub use self::layout::*;

mod block_checksum;
pub use self::block_checksum::{
    BlockChecksum, ChecksumBuilder, ChecksumHeader, ChecksumVerify, CHECKSUM_FILE_SUFFIX,
    DEFAULT_CHECKSUM_CHUNK_SIZE,
};

mod block_io_context;
pub use self::block_io_context::{BlockReadContext, BlockWriteContext, OwnedBlockWrite};

mod file_io_backend;
pub use self::file_io_backend::FileIoBackend;

#[cfg(target_os = "linux")]
mod staged_write;
#[cfg(target_os = "linux")]
pub use self::staged_write::{StagedFileWriter, StagedPayload, StagedReadView, StagedVisibility};

#[cfg(target_os = "linux")]
mod uring;

#[cfg(all(target_os = "linux", feature = "write-bench-profile"))]
pub mod write_bench_profile;

pub mod write_watermark;
pub use self::write_watermark::WATERMARK_FILE_SUFFIX;

mod vfs_dataset;
pub use self::vfs_dataset::{FileOpenReservation, VfsDataset};

pub type BlockDataset = VfsDataset;
