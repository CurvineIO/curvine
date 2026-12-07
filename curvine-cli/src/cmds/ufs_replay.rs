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

use clap::{Parser, Subcommand};
use curvine_client_core::file::FsClient;
use curvine_core_error::CommonResult;
use curvine_model::UfsReplayStatus;
use std::sync::Arc;

#[derive(Parser, Debug)]
pub struct UfsReplayCommand {
    #[command(subcommand)]
    action: UfsReplayAction,
}

#[derive(Subcommand, Debug)]
pub enum UfsReplayAction {
    /// Show how far the active master's UFS replay is and what it is stuck on
    ///
    /// The master replays the UFS side effects of journal entries in
    /// `(ufs_applied, applied]` strictly in order. When one entry keeps
    /// failing, this prints its journal index, the last error and the UFS
    /// operations it carries, which is what `skip` would give up.
    #[command(name = "status")]
    Status,

    /// Make the active master's UFS replay step over journal entries
    ///
    /// The UFS effects of a skipped entry are NOT performed: the replay
    /// watermark moves past it and the UFS can diverge from the Curvine
    /// namespace for the paths `status` lists. Re-export or fix those paths by
    /// hand afterwards.
    ///
    /// Every index must still be owed, that is inside `(ufs_applied, applied]`;
    /// otherwise the whole request is rejected. The registration lives in the
    /// memory of the active master only: it is dropped when the active master
    /// changes, and must then be issued again if the entry still fails there.
    #[command(name = "skip")]
    Skip {
        /// Journal index to skip, as reported by `ufs-replay status`
        #[arg(value_name = "INDEX", required = true, num_args = 1..)]
        indexes: Vec<u64>,
    },
}

impl UfsReplayCommand {
    pub async fn execute(&self, client: Arc<FsClient>) -> CommonResult<()> {
        match &self.action {
            UfsReplayAction::Status => {
                print_status(&client.ufs_replay_status().await?);
                Ok(())
            }
            UfsReplayAction::Skip { indexes } => {
                let status = client.ufs_replay_skip(indexes.clone()).await?;
                println!(
                    "registered for skipping: {} (UFS effects of these entries will NOT be performed)",
                    join(indexes)
                );
                print_status(&status);
                Ok(())
            }
        }
    }
}

fn join(indexes: &[u64]) -> String {
    let indexes: Vec<String> = indexes.iter().map(u64::to_string).collect();
    indexes.join(", ")
}

fn print_status(status: &UfsReplayStatus) {
    print!("{}", format_status(status));
}

fn format_status(status: &UfsReplayStatus) -> String {
    let mut out = String::new();
    out.push_str(&format!("leader: {}\n", status.is_leader));
    out.push_str(&format!("applied: {}\n", status.applied));
    out.push_str(&format!("ufs_applied: {}\n", status.ufs_applied));
    out.push_str(&format!("pending: {}\n", status.pending));
    out.push_str(&format!("stalled: {}\n", status.stalled));
    if status.skip_indexes.is_empty() {
        out.push_str("skip registered: none\n");
    } else {
        out.push_str(&format!(
            "skip registered: {}\n",
            join(&status.skip_indexes)
        ));
    }

    match &status.failing {
        None => out.push_str("failing entry: none\n"),
        Some(failing) => {
            out.push_str(&format!("failing entry: {}\n", failing.index));
            out.push_str(&format!("  failures: {}\n", failing.failures));
            out.push_str(&format!("  failing for: {} ms\n", failing.failing_for_ms));
            out.push_str(&format!("  error: {}\n", failing.error));
            out.push_str("  ufs ops:\n");
            for op in &failing.ops {
                match &op.dst {
                    Some(dst) => out.push_str(&format!("    {} {} -> {}\n", op.kind, op.path, dst)),
                    None => out.push_str(&format!("    {} {}\n", op.kind, op.path)),
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::{UfsReplayFailing, UfsReplayOp};

    #[test]
    fn status_names_the_failing_entry_and_its_ops() {
        let status = UfsReplayStatus {
            applied: 12,
            ufs_applied: 9,
            pending: 3,
            stalled: true,
            is_leader: true,
            skip_indexes: vec![11],
            failing: Some(UfsReplayFailing {
                index: 10,
                failures: 4,
                failing_for_ms: 61_000,
                error: "bad request".to_string(),
                ops: vec![
                    UfsReplayOp {
                        kind: "mkdir".to_string(),
                        path: "/mnt/a".to_string(),
                        dst: None,
                    },
                    UfsReplayOp {
                        kind: "rename".to_string(),
                        path: "/mnt/a".to_string(),
                        dst: Some("/mnt/b".to_string()),
                    },
                ],
            }),
        };

        let text = format_status(&status);
        assert!(text.contains("pending: 3\n"), "{text}");
        assert!(text.contains("skip registered: 11\n"), "{text}");
        assert!(text.contains("failing entry: 10\n"), "{text}");
        assert!(text.contains("  error: bad request\n"), "{text}");
        assert!(text.contains("    mkdir /mnt/a\n"), "{text}");
        assert!(text.contains("    rename /mnt/a -> /mnt/b\n"), "{text}");
    }
}
