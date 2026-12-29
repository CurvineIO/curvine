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

use crate::cmds::*;
use clap::Subcommand;

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Run Curvine benchmarks
    #[command(name = "bench")]
    Bench(BenchCommand),

    #[command(name = "fs")]
    Fs(FsCommand),

    /// Inspect block replica health
    #[command(name = "fsck")]
    Fsck(FsckCommand),

    #[command(name = "report")]
    Report(ReportCommand),

    /// Loading external files into Curvine
    #[command(name = "load")]
    Load(LoadCommand),

    /// Exporting Curvine files to mounted UFS
    #[command(name = "export")]
    Export(ExportCommand),

    /// Query transfer task status
    #[command(name = "transfer-status", hide = true)]
    TransferStatus(TransferStatusCommand),

    /// Cancel transfer task
    #[command(name = "cancel-transfer", hide = true)]
    CancelTransfer(CancelTransferCommand),

    /// Manage transfer jobs
    #[command(name = "transfer")]
    Transfer(TransferCommand),

    /// mount ufs to curvine
    #[command(name = "mount")]
    Mount(MountCommand),

    /// unmount ufs
    #[command(name = "umount")]
    UnMount(UnMountCommand),

    /// Node command
    #[command(name = "node")]
    Node(NodeCommand),

    /// Master metadata snapshot command
    #[command(name = "snapshot")]
    Snapshot(SnapshotCommand),

    /// Inspect the master's UFS replay, or make it skip a stuck journal entry
    #[command(name = "ufs-replay")]
    UfsReplay(UfsReplayCommand),

    /// Convert master metadata written by a pre-codec build
    #[command(name = "meta-upgrade")]
    MetaUpgrade(MetaUpgradeCommand),

    /// show cli version
    #[command(name = "version")]
    Version,

    /// Print a shell completion script for `cv` (bash, zsh, fish, powershell, elvish)
    #[command(name = "completion")]
    Completion {
        /// Shell to generate the completion script for
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
}

impl Commands {
    /// Whether this subcommand can hold writer markers that need the session
    /// lease to be reclaimed if the process exits uncleanly.
    pub fn keeps_client_session(&self) -> bool {
        match self {
            Commands::Bench(_) => true,
            Commands::Fs(command) => command.keeps_client_session(),
            _ => false,
        }
    }
}
