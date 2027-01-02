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

use crate::fs::fuse_reader::mono_ms;
use crate::fs::state::NodeState;
use crate::fuse_metrics::FuseMetrics;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use log::debug;
use std::sync::{Arc, Weak};
use std::time::Duration;

/// Periodically give back the prefetch memory that readers of open-but-idle
/// file handles still hold.
///
/// The kernel owns open handles, so a workload that opens one handle per file
/// and never closes it (a random-access training reader over thousands of
/// shards is the motivating case) keeps every reader's UFS window alive until
/// the process exits. Sweeping at half the TTL catches an idle handle within
/// about 1.5 TTLs. The ask is queued on the reader's own task, behind reads
/// already enqueued; a handle read again in the meantime simply refetches the
/// dropped remainder once. Each sweep advances `curvine_fuse_reader_reclaim_*`
/// metrics, so the reaper is visible without watching process RSS.
pub(crate) struct ReaderReclaimTask;

impl ReaderReclaimTask {
    pub(crate) fn start(rt: Arc<Runtime>, state: Weak<NodeState>, ttl: Duration) {
        let ttl_ms = ttl.as_millis() as u64;
        if ttl_ms == 0 {
            return;
        }

        let interval = (ttl_ms / 2).max(1);
        rt.spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(interval)).await;
                let Some(state) = state.upgrade() else {
                    return;
                };
                let sweep = state.reclaim_idle_readers(mono_ms(), ttl_ms).await;
                FuseMetrics::with(|m| m.record_reader_reclaim(sweep.asked, sweep.released));
                if sweep.released > 0 {
                    debug!(
                        "idle reader reclaim asked {} handle(s), released {}",
                        sweep.asked, sweep.released
                    );
                }
            }
        });
    }
}
