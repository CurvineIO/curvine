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

#![cfg(target_os = "linux")]

//! `compio_read_common` with checksum verification, and a corrupted block.

mod compio_read_common;

use compio_read_common::Run;
use curvine_core_error::CommonResult;

#[test]
fn compio_worker_verifies_checksums_on_the_shard() -> CommonResult<()> {
    compio_read_common::run(Run {
        verify: true,
        splice: true,
        ..Run::default()
    })
}
