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

// Scale checks; run explicitly with `cargo test -p curvine-master --lib -- --ignored`.
use crate::master::quota::Clock;

#[test]
#[ignore = "1B sparse IDs; run explicitly"]
fn billion_ids() {
    let clock = Clock::new();
    for id in 0..1_000_000_000 {
        clock.touch(id);
    }
    for id in (0..1_000_000_000).step_by(65536) {
        assert!(clock.take(id));
        assert!(!clock.take(id));
    }
}

#[test]
fn sparse_ids() {
    let clock = Clock::new();
    for id in 0..1_000_000i64 {
        let sparse = id.wrapping_mul(0x517cc1b727220a95) & i64::MAX;
        clock.touch(sparse);
        assert!(clock.take(sparse));
    }
}
