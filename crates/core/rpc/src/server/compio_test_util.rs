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

use std::io::ErrorKind;

/// A Compio runtime for tests that need a real ring.
///
/// `None` where the kernel or a seccomp profile does not allow io_uring, as in
/// many containers. Jobs that must exercise io_uring set
/// `CURVINE_REQUIRE_IO_URING=1`, which turns that case into a failure.
pub(super) fn ring_runtime() -> Option<compio::runtime::Runtime> {
    let required = std::env::var("CURVINE_REQUIRE_IO_URING").as_deref() == Ok("1");
    match compio::runtime::Runtime::new() {
        Ok(runtime) => Some(runtime),
        Err(error)
            if !required
                && matches!(
                    error.kind(),
                    ErrorKind::PermissionDenied | ErrorKind::Unsupported
                ) =>
        {
            eprintln!("skipped: io_uring is unavailable: {error}");
            None
        }
        Err(error) => panic!("create Compio runtime: {error}"),
    }
}

/// A new file holding `content`. The caller removes it.
pub(super) fn temp_file(content: &[u8]) -> std::path::PathBuf {
    let path = std::path::PathBuf::from(curvine_runtime::common::Utils::test_file());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, content).unwrap();
    path
}
