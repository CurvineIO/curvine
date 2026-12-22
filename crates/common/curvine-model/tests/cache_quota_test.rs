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

use curvine_model::{ContentSummary, ProtoUtils};

#[test]
fn absent_cache_counters_are_distinct_from_zero() {
    let legacy = ProtoUtils::content_summary_from_pb(Default::default());
    assert_eq!(legacy.cache_bytes, None);
    assert_eq!(legacy.cache_reserved_bytes, None);
    assert_eq!(legacy.cache_releasing_bytes, None);
    let summary = ContentSummary {
        cache_bytes: Some(0),
        cache_reserved_bytes: Some(4),
        cache_releasing_bytes: Some(8),
        ..Default::default()
    };
    let pb = ProtoUtils::content_summary_to_pb(summary.clone());
    assert_eq!(ProtoUtils::content_summary_from_pb(pb), summary);
}
