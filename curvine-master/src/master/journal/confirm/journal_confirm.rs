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

use super::ConfirmedWatermark;
use curvine_core_error::err_ext;
use curvine_error::{FsError, FsResult};
use tokio::sync::watch;

#[derive(Clone)]
pub struct JournalConfirm {
    tx: watch::Sender<ConfirmedWatermark>,
}

impl Default for JournalConfirm {
    fn default() -> Self {
        Self::new()
    }
}

impl JournalConfirm {
    pub fn new() -> Self {
        let (tx, _rx) = watch::channel(ConfirmedWatermark::default());
        Self { tx }
    }

    pub fn confirm(&self, op_id: u64) {
        let _ = self.tx.send_if_modified(|w| {
            if !w.closed && op_id > w.op_id {
                w.op_id = op_id;
                true
            } else {
                false
            }
        });
    }

    pub fn close(&self) {
        self.tx.send_modify(|w| w.closed = true);
    }

    pub async fn wait(&self, op_id: u64) -> FsResult<()> {
        let mut rx = self.tx.subscribe();
        let reached = rx
            .wait_for(|w| w.op_id >= op_id || w.closed)
            .await
            .map(|w| w.op_id >= op_id)
            .unwrap_or(false);
        if reached {
            Ok(())
        } else {
            err_ext!(FsError::not_leader(
                "journal closed before write was confirmed"
            ))
        }
    }
}
