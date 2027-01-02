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
use curvine_core_error::{err_box, CommonResult};
use curvine_model::{UfsReplayOp, UfsReplaySkipResult, UfsReplayStatus, UfsReplayUnskipResult};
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

    /// Make the active master's UFS replay step over a journal entry
    ///
    /// The UFS effects of a skipped entry are NOT performed: the replay
    /// watermark moves past it and the UFS can diverge from the Curvine
    /// namespace for the paths this command prints. Re-export or fix those
    /// paths by hand afterwards.
    ///
    /// By default the only index accepted is the entry the replay is failing
    /// on, as `status` reports it. `--any` accepts every index that is still
    /// owed, that is inside `(ufs_applied, applied]`, including entries the
    /// replay has not reached yet. One bad index rejects the whole request.
    ///
    /// The registration lives in the memory of the active master. Until the
    /// replay consumes it, `unskip` withdraws it and a change of the active
    /// master drops it. Once the replay has stepped over the entry the skip
    /// is permanent: the new watermark is journaled, and no master retries
    /// the entry after a failover or a restart.
    #[command(name = "skip")]
    Skip {
        /// Also accept owed indexes other than the entry the replay is
        /// failing on
        #[arg(long)]
        any: bool,

        /// Journal index to skip, as reported by `ufs-replay status`
        #[arg(value_name = "INDEX", required = true, num_args = 1..)]
        indexes: Vec<u64>,
    },

    /// Withdraw a skip the replay has not consumed yet
    ///
    /// Prints which registrations were withdrawn in time; those entries are
    /// replayed as usual. A skip the replay already consumed cannot be
    /// withdrawn.
    #[command(name = "unskip")]
    Unskip {
        /// Journal index whose skip registration is withdrawn
        #[arg(value_name = "INDEX", required = true, num_args = 1..)]
        indexes: Vec<u64>,
    },
}

impl UfsReplayCommand {
    pub async fn execute(&self, client: Arc<FsClient>) -> CommonResult<()> {
        match &self.action {
            UfsReplayAction::Status => {
                print!("{}", format_status(&client.ufs_replay_status().await?));
                Ok(())
            }
            UfsReplayAction::Skip { any, indexes } => {
                if !*any {
                    // The master applies the same rule. It is checked here as
                    // well because a master that predates the `force` flag
                    // ignores it and registers any owed index.
                    check_failing(indexes, &client.ufs_replay_status().await?)?;
                }
                let result = client.ufs_replay_skip(indexes.clone(), *any).await?;
                print!("{}", format_skip(indexes, &result));
                Ok(())
            }
            UfsReplayAction::Unskip { indexes } => {
                let result = client.ufs_replay_unskip(indexes.clone()).await?;
                print!("{}", format_unskip(&result));
                Ok(())
            }
        }
    }
}

/// Refuses indexes other than the entry the replay is failing on.
fn check_failing(indexes: &[u64], status: &UfsReplayStatus) -> CommonResult<()> {
    let failing = status.failing.as_ref().map(|x| x.index);
    let Some(index) = indexes.iter().find(|x| Some(**x) != failing) else {
        return Ok(());
    };
    match failing {
        Some(failing) => err_box!(
            "index {} is not the entry the replay is failing on ({}); pass --any to skip \
             another owed entry",
            index,
            failing
        ),
        None => err_box!(
            "the replay is not failing on any entry, so index {} is not stuck; pass --any to \
             skip an owed entry ahead of the replay",
            index
        ),
    }
}

fn join(indexes: &[u64]) -> String {
    let indexes: Vec<String> = indexes.iter().map(u64::to_string).collect();
    indexes.join(", ")
}

fn push_ops(out: &mut String, ops: &[UfsReplayOp]) {
    for op in ops {
        match &op.dst {
            Some(dst) => out.push_str(&format!("    {} {} -> {}\n", op.kind, op.path, dst)),
            None => out.push_str(&format!("    {} {}\n", op.kind, op.path)),
        }
    }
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
            push_ops(&mut out, &failing.ops);
        }
    }
    out
}

/// What was registered and, per entry, the UFS operations given up.
fn format_skip(indexes: &[u64], result: &UfsReplaySkipResult) -> String {
    // The registry is a set and `entries` describes each index once, so the
    // request is printed deduped and sorted too: naming an index twice
    // registers it once.
    let mut named = indexes.to_vec();
    named.sort_unstable();
    named.dedup();
    let mut out = format!(
        "registered for skipping: {} (UFS effects of these entries will NOT be performed)\n",
        join(&named)
    );
    for entry in &result.entries {
        match &entry.error {
            Some(error) => out.push_str(&format!(
                "entry {}: its UFS operations are unknown: {}\n",
                entry.index, error
            )),
            None if entry.ops.is_empty() => out.push_str(&format!(
                "entry {}: carries no UFS operation\n",
                entry.index
            )),
            None => {
                out.push_str(&format!("entry {} gives up:\n", entry.index));
                push_ops(&mut out, &entry.ops);
            }
        }
    }
    // A master that predates the field describes nothing.
    let undescribed: Vec<u64> = named
        .iter()
        .copied()
        .filter(|index| result.entries.iter().all(|entry| entry.index != *index))
        .collect();
    if !undescribed.is_empty() {
        out.push_str(&format!(
            "the master did not describe: {} (it runs an older build; its log names the \
             skipped operations)\n",
            join(&undescribed)
        ));
    }
    out.push_str(&format!(
        "to withdraw before the replay consumes it: cv ufs-replay unskip {}\n",
        named
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(" ")
    ));
    out.push_str(&format_status(&result.status));
    out
}

fn format_unskip(result: &UfsReplayUnskipResult) -> String {
    let mut out = String::new();
    if !result.withdrawn.is_empty() {
        out.push_str(&format!(
            "withdrawn: {} (these entries will be replayed as usual)\n",
            join(&result.withdrawn)
        ));
    }
    // Consuming a skip moves the watermark in the same step, so an index at or
    // below it was passed before the withdrawal arrived.
    let (passed, absent): (Vec<u64>, Vec<u64>) = result
        .not_registered
        .iter()
        .partition(|index| **index <= result.status.ufs_applied);
    if !passed.is_empty() {
        out.push_str(&format!(
            "NOT withdrawn, the replay is already past: {} (the master log says whether an \
             entry was skipped or replayed)\n",
            join(&passed)
        ));
    }
    if !absent.is_empty() {
        out.push_str(&format!(
            "NOT withdrawn, no skip is registered for: {}\n",
            join(&absent)
        ));
    }
    out.push_str(&format_status(&result.status));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::{UfsReplayEntry, UfsReplayFailing};

    fn op(kind: &str, path: &str, dst: Option<&str>) -> UfsReplayOp {
        UfsReplayOp {
            kind: kind.to_string(),
            path: path.to_string(),
            dst: dst.map(str::to_string),
        }
    }

    fn failing_status() -> UfsReplayStatus {
        UfsReplayStatus {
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
                    op("mkdir", "/mnt/a", None),
                    op("rename", "/mnt/a", Some("/mnt/b")),
                ],
            }),
        }
    }

    #[test]
    fn status_names_the_failing_entry_and_its_ops() {
        let text = format_status(&failing_status());
        assert!(text.contains("pending: 3\n"), "{text}");
        assert!(text.contains("skip registered: 11\n"), "{text}");
        assert!(text.contains("failing entry: 10\n"), "{text}");
        assert!(text.contains("  error: bad request\n"), "{text}");
        assert!(text.contains("    mkdir /mnt/a\n"), "{text}");
        assert!(text.contains("    rename /mnt/a -> /mnt/b\n"), "{text}");
    }

    #[test]
    fn skip_without_any_takes_only_the_failing_index() {
        let status = failing_status();
        assert!(check_failing(&[10], &status).is_ok());
        assert!(check_failing(&[10, 10], &status).is_ok());

        // The neighbour of the failing entry is the typo the guard exists for.
        let err = check_failing(&[11], &status).unwrap_err().to_string();
        assert!(
            err.contains("index 11 is not the entry the replay is failing on (10)"),
            "{err}"
        );
        assert!(err.contains("--any"), "{err}");
        // One stray index refuses the request even next to the right one.
        assert!(check_failing(&[10, 11], &status).is_err());

        let idle = UfsReplayStatus {
            failing: None,
            ..status
        };
        let err = check_failing(&[10], &idle).unwrap_err().to_string();
        assert!(err.contains("not failing on any entry"), "{err}");
    }

    #[test]
    fn skip_prints_what_each_named_entry_gives_up() {
        let result = UfsReplaySkipResult {
            status: failing_status(),
            entries: vec![
                UfsReplayEntry {
                    index: 10,
                    ops: vec![op("rename", "/mnt/a", Some("/mnt/b"))],
                    error: None,
                },
                UfsReplayEntry {
                    index: 11,
                    ops: vec![],
                    error: None,
                },
                UfsReplayEntry {
                    index: 12,
                    ops: vec![],
                    error: Some("cannot decode journal entry 12".to_string()),
                },
            ],
        };

        let text = format_skip(&[12, 10, 11], &result);
        assert!(
            text.contains("entry 10 gives up:\n    rename /mnt/a -> /mnt/b\n"),
            "{text}"
        );
        assert!(
            text.contains("entry 11: carries no UFS operation\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "entry 12: its UFS operations are unknown: cannot decode journal entry 12\n"
            ),
            "{text}"
        );
        assert!(!text.contains("did not describe"), "{text}");
        assert!(text.contains("cv ufs-replay unskip 10 11 12\n"), "{text}");
        // The registry is a set, so the header names each index once, sorted.
        assert!(
            text.starts_with("registered for skipping: 10, 11, 12 "),
            "{text}"
        );
    }

    // A master built before the response carried `entries` registers the skip
    // and describes nothing; the operator must be told, not shown silence.
    #[test]
    fn skip_says_when_the_master_described_nothing() {
        let result = UfsReplaySkipResult {
            status: failing_status(),
            entries: vec![],
        };
        let text = format_skip(&[10, 10], &result);
        assert!(
            text.starts_with("registered for skipping: 10 "),
            "a duplicate index is registered once: {text}"
        );
        assert!(
            text.contains("the master did not describe: 10 (it runs an older build"),
            "{text}"
        );
    }

    #[test]
    fn unskip_tells_a_withdrawal_from_one_that_came_too_late() {
        let result = UfsReplayUnskipResult {
            // The replay is at 9: index 9 was passed, 11 and 12 are owed.
            status: failing_status(),
            withdrawn: vec![11],
            not_registered: vec![9, 12],
        };
        let text = format_unskip(&result);
        assert!(text.contains("withdrawn: 11 (these entries"), "{text}");
        assert!(
            text.contains("NOT withdrawn, the replay is already past: 9 "),
            "{text}"
        );
        assert!(
            text.contains("NOT withdrawn, no skip is registered for: 12\n"),
            "{text}"
        );
    }
}
