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

use curvine_core_error::CommonResult;
use curvine_fs_api::Path;
use curvine_runtime::common::ByteUnit;
use curvine_unified_fs::UnifiedFileSystem;

#[derive(Debug)]
pub enum FreeCommand {
    Free { path: String, recursive: bool },
}

impl FreeCommand {
    pub async fn execute(&self, client: UnifiedFileSystem) -> CommonResult<()> {
        match self {
            FreeCommand::Free { path, recursive } => {
                if path.trim().is_empty() {
                    return Err("Path cannot be empty".into());
                }

                let path = Path::from_str(path)?;
                let res = client.free(&path, *recursive).await?;

                let bytes = u64::try_from(res.bytes).unwrap_or(0);
                println!(
                    "inodes: {}, space: {}",
                    res.inodes,
                    ByteUnit::byte_to_string(bytes),
                );
                Ok(())
            }
        }
    }
}
