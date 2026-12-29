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

//! See `compio_read_common`. Linked splice is on too: a cached range is not
//! linked then.

mod compio_read_common;

use compio_read_common::Run;
use curvine_core_error::CommonResult;

#[test]
fn compio_cached_splice_read_preserves_exact_bytes_counts_and_path() -> CommonResult<()> {
    compio_read_common::run(Run {
        splice: true,
        linked: true,
        cached: true,
        ..Run::default()
    })
}
