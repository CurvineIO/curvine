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

mod fs_error;
pub mod grpc;

pub use self::fs_error::*;

pub type FsResult<T> = Result<T, FsError>;

/// Maximum supported file size (32 TiB).
///
/// This is the absolute cap. The effective cap is
/// `min(MAX_FILE_SIZE, block_size * MAX_FILE_BLOCKS)`: the master materializes
/// one `BlockMeta` per block and serializes the whole inode into one raft entry
/// (the RPC frame limit is 64 MiB). At the default 128 MiB block size the two
/// limits coincide (32 TiB = 262,144 blocks, ~19 MiB of metadata); with a 1 MiB
/// block size the block cap allows only 256 GiB. Files already larger than the
/// cap stay readable and can be truncated down, but extending or truncating
/// above it returns `EFBIG` (previously a 1 PiB truncate built a ~536 MiB raft
/// entry that could never be replicated).
pub const MAX_FILE_SIZE: i64 = 1 << 45;

/// Maximum number of `BlockMeta` entries the master will materialize for one
/// file. Derived from the raft frame budget, not from the file-size constant:
/// a deployment may use a smaller block size than 128 MiB.
pub const MAX_FILE_BLOCKS: i64 = 1 << 18;
