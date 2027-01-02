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

// cmds::bench::execute monomorphizes deep UnifiedFileSystem async types.
#![recursion_limit = "256"]

mod cmds;
mod commands;
mod upgrade;
mod util;

use clap::{error::ErrorKind, CommandFactory, Parser};
use commands::Commands;
use curvine_build_info::version;
use curvine_config::{ClusterConf, ConfigLoader};
use curvine_core_error::{err_box, CommonResult};
use curvine_net::net::InetAddr;
use curvine_runtime::common::{Logger, Utils};
use curvine_runtime::runtime::RpcRuntime;
use curvine_transfer_client::TransferClient;
use curvine_unified_fs::UnifiedFileSystem;
use std::process::ExitCode;
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(
    author,
    version = version::full_version(),
    about,
    long_about = None
)]
pub struct CurvineArgs {
    /// Print the component version in JSON format and exit
    #[arg(long, global = true)]
    pub version_json: bool,

    /// Configuration file path (optional)
    #[arg(long, help = "Configuration file path (optional)", global = true)]
    pub conf: Option<String>,

    /// Master address list (e.g., 'm1:8995,m2:8995')
    #[arg(
        long,
        help = "Master address list (e.g., 'm1:8995,m2:8995')",
        global = true
    )]
    pub master_addrs: Option<String>,

    #[command(subcommand)]
    command: Option<Commands>,
}

pub struct ConfLoadResult {
    pub conf: ClusterConf,
    pub source: String,
}

impl CurvineArgs {
    /// Get cluster configuration with priority: CLI args > config file > env vars > defaults
    pub fn get_conf(&self) -> CommonResult<ClusterConf> {
        Ok(self.get_conf_with_source(false)?.conf)
    }

    pub fn get_conf_with_source(
        &self,
        enable_default_discovery: bool,
    ) -> CommonResult<ConfLoadResult> {
        let conf_path = self.resolve_conf_path(enable_default_discovery);

        let (mut conf, mut source) = if let Some((path, source)) = conf_path {
            match ClusterConf::from(&path) {
                Ok(c) => (c, format!("{} ({})", source, path)),
                Err(e) => {
                    eprintln!("Warning: Failed to load config file '{}': {}", path, e);
                    eprintln!("Using default configuration");
                    (
                        Self::create_default_conf(),
                        format!("default configuration (failed to load {})", path),
                    )
                }
            }
        } else {
            (
                Self::create_default_conf(),
                "default configuration".to_string(),
            )
        };

        // Priority 2: Override with CLI master_addrs if provided
        if let Some(master_addrs) = &self.master_addrs {
            let vec = match InetAddr::parse_list(master_addrs) {
                Ok(vec) => vec,
                Err(e) => {
                    return err_box!(
                        "Invalid master_addrs format: '{}'. Expected format: 'host1:port1,host2:port2': {}",
                        master_addrs,
                        e
                    );
                }
            };
            conf.client.master_addrs = vec;
            source = format!("{} + --master_addrs override", source);
        }

        // Initialize configuration (parse string values to actual types)
        conf.client.init()?;

        Ok(ConfLoadResult { conf, source })
    }

    fn create_default_conf() -> ClusterConf {
        ClusterConf::default()
    }

    fn resolve_conf_path(&self, enable_default_discovery: bool) -> Option<(String, String)> {
        // Unified discovery shared with the server/fuse/sdk entrypoints:
        // `--conf` > CURVINE_CONF_FILE > well-known locations. When default
        // discovery is disabled, only explicitly configured sources apply.
        let discovered = if enable_default_discovery {
            ConfigLoader::discover(self.conf.as_deref())
        } else {
            ConfigLoader::discover_configured(self.conf.as_deref())
        }?;

        Some((
            discovered.path.to_string_lossy().to_string(),
            discovered.source,
        ))
    }
}

fn main() -> ExitCode {
    // Print a failure once, in Display form. Returning the error from `main`
    // would make `Result`'s `Termination` impl print it again with `Debug`.
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {}", e);
            ExitCode::FAILURE
        }
    }
}

/// Name users type for the CLI: `build/bin/cv` wraps the `curvine-cli` binary.
const COMPLETION_BIN_NAME: &str = "cv";

/// Write the completion script for `shell` to `out`.
fn write_completion(shell: clap_complete::Shell, out: &mut dyn std::io::Write) {
    let mut cmd = CurvineArgs::command();
    clap_complete::generate(shell, &mut cmd, COMPLETION_BIN_NAME, out);
}

fn prepare_cli_conf(mut conf: ClusterConf, command: Option<&Commands>) -> ClusterConf {
    // Short-lived CLI invocations exit as soon as they finish; disabling client
    // session heartbeats prevents an initial ClientHeartbeat RPC from racing
    // with exit and logging resets on the master or registering transient
    // sessions. Commands that stream writes keep heartbeats so a killed process
    // still has its writer markers reclaimed when the session lease expires.
    if !command.is_some_and(Commands::keeps_client_session) {
        conf.client.heartbeat_interval_ms = 0;
    }
    conf
}

fn run() -> CommonResult<()> {
    // Mutable so the offline subcommand can be taken out before any client is
    // built.
    let mut args = CurvineArgs::parse();
    if args.version_json {
        let json = match version::component_version_json("cli") {
            Ok(json) => json,
            Err(e) => return err_box!("Failed to serialize component version: {}", e),
        };
        println!("{}", json);
        return Ok(());
    }
    if args.command.is_none() {
        CurvineArgs::command()
            .error(
                ErrorKind::MissingSubcommand,
                "a subcommand is required unless --version-json is provided",
            )
            .exit();
    }

    Utils::set_panic_exit_hook();

    // Offline maintenance talks to files, not to the cluster, so it runs before
    // any UnifiedFileSystem is created. Taking the command here is safe: the
    // matching branch returns and leaves the fall-through path untouched.
    if matches!(&args.command, Some(Commands::MetaUpgrade(_))) {
        if let Some(Commands::MetaUpgrade(command)) = args.command.take() {
            return command.execute(args.conf.as_deref());
        }
    }

    if let Some(Commands::Completion { shell }) = args.command {
        write_completion(shell, &mut std::io::stdout());
        return Ok(());
    }

    if matches!(args.command, Some(Commands::Version)) {
        // Same string as `--version`: the release version plus the commit this
        // binary was built from. Never `env!("CARGO_PKG_VERSION")`, which
        // ignores BUILD_VERSION and reports the stale Cargo workspace number.
        println!("curvine-cli {}", version::full_version());
        return Ok(());
    }

    let enable_default_discovery = matches!(args.command, Some(Commands::Bench(_)));
    let conf_load = args.get_conf_with_source(enable_default_discovery)?;
    let conf = prepare_cli_conf(conf_load.conf, args.command.as_ref());
    let conf_source = conf_load.source;
    Logger::init(conf.cli.log.clone());

    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let curvine_fs = UnifiedFileSystem::with_rt(conf.clone(), rt.clone())?;
    let fs_client = curvine_fs.fs_client();
    let transfer_client = TransferClient::with_rt(&conf, rt.clone())?;

    rt.block_on(async move {
        match args.command {
            Some(Commands::Bench(cmd)) => cmd.execute(curvine_fs, conf_source.clone()).await,
            Some(Commands::Fs(cmd)) => cmd.execute(curvine_fs).await,
            Some(Commands::Fsck(cmd)) => cmd.execute(fs_client).await,
            Some(Commands::Report(cmd)) => cmd.execute(curvine_fs).await,
            Some(Commands::Load(cmd)) => {
                cmd.execute_transfer(curvine_fs.clone(), transfer_client.clone())
                    .await
            }
            Some(Commands::Export(cmd)) => {
                cmd.execute_transfer(curvine_fs.clone(), transfer_client.clone())
                    .await
            }
            Some(Commands::TransferStatus(cmd)) => {
                cmd.execute_transfer_only(transfer_client.clone()).await
            }
            Some(Commands::CancelTransfer(cmd)) => {
                cmd.execute_transfer_only(transfer_client.clone()).await
            }
            Some(Commands::Transfer(cmd)) => cmd.execute(transfer_client.clone()).await,
            Some(Commands::Mount(cmd)) => cmd.execute(curvine_fs, transfer_client.clone()).await,
            Some(Commands::UnMount(cmd)) => cmd.execute(fs_client).await,
            Some(Commands::Node(cmd)) => cmd.execute(fs_client, conf.clone()).await,
            Some(Commands::Snapshot(cmd)) => cmd.execute(fs_client).await,
            Some(Commands::UfsReplay(cmd)) => cmd.execute(fs_client).await,
            // Handled before the client is created.
            Some(Commands::MetaUpgrade(_)) => Ok(()),
            Some(Commands::Version) | Some(Commands::Completion { .. }) | None => Ok(()),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn export_subcommand_is_available() {
        let args = CurvineArgs::try_parse_from(["curvine", "export", "/mnt/file", "--watch"])
            .expect("export command should parse");

        assert!(matches!(args.command, Some(Commands::Export(_))));
    }

    #[test]
    fn fsck_flags_are_available() {
        let args = CurvineArgs::try_parse_from([
            "curvine",
            "fsck",
            "/data",
            "--detail",
            "--list-page-size",
            "512",
        ])
        .expect("fsck command should parse");

        let Some(Commands::Fsck(command)) = args.command else {
            panic!("expected fsck command");
        };
        assert_eq!(command.path, "/data");
        assert!(command.detail);
        assert_eq!(command.list_page_size, 512);
    }

    #[test]
    fn fsck_list_page_size_defaults_and_enforces_bounds() {
        let args = CurvineArgs::try_parse_from(["curvine", "fsck", "/data"])
            .expect("default fsck command should parse");
        let Some(Commands::Fsck(command)) = args.command else {
            panic!("expected fsck command");
        };
        assert_eq!(command.list_page_size, 256);

        for value in ["0", "4097", "-1", "1.5", "abc"] {
            assert!(
                CurvineArgs::try_parse_from([
                    "curvine",
                    "fsck",
                    "/data",
                    "--list-page-size",
                    value,
                ])
                .is_err(),
                "accepted {value}"
            );
        }
    }

    #[test]
    fn snapshot_create_subcommand_is_available() {
        let args = CurvineArgs::try_parse_from(["curvine", "snapshot", "create"])
            .expect("snapshot create should parse");

        assert!(matches!(args.command, Some(Commands::Snapshot(_))));

        let args = CurvineArgs::try_parse_from(["curvine", "snapshot", "create", "--force"])
            .expect("snapshot create --force should parse");

        assert!(matches!(args.command, Some(Commands::Snapshot(_))));
    }

    #[test]
    fn ufs_replay_subcommands_are_available() {
        let args = CurvineArgs::try_parse_from(["curvine", "ufs-replay", "status"])
            .expect("ufs-replay status should parse");
        assert!(matches!(args.command, Some(Commands::UfsReplay(_))));

        let args = CurvineArgs::try_parse_from(["curvine", "ufs-replay", "skip", "12", "13"])
            .expect("ufs-replay skip should parse");
        assert!(matches!(args.command, Some(Commands::UfsReplay(_))));

        assert!(
            CurvineArgs::try_parse_from(["curvine", "ufs-replay", "skip"]).is_err(),
            "skip needs at least one index"
        );

        for args in [
            vec!["curvine", "ufs-replay", "skip", "--any", "12", "13"],
            vec!["curvine", "ufs-replay", "unskip", "12", "13"],
        ] {
            let parsed = CurvineArgs::try_parse_from(&args)
                .unwrap_or_else(|e| panic!("{:?} should parse: {}", args, e));
            assert!(matches!(parsed.command, Some(Commands::UfsReplay(_))));
        }
        assert!(
            CurvineArgs::try_parse_from(["curvine", "ufs-replay", "unskip"]).is_err(),
            "unskip needs at least one index"
        );
    }

    #[test]
    fn version_json_does_not_require_subcommand() {
        let args = CurvineArgs::try_parse_from(["curvine", "--version-json"])
            .expect("version json should parse without subcommand");

        assert!(args.version_json);
        assert!(args.command.is_none());
    }

    #[test]
    fn bare_invocation_parses_so_custom_missing_subcommand_path_runs() {
        let args = CurvineArgs::try_parse_from(["curvine"])
            .expect("bare invocation should parse so main can emit MissingSubcommand");

        assert!(args.command.is_none());
    }

    #[test]
    fn completion_subcommand_parses_every_shell() {
        for shell in ["bash", "zsh", "fish", "powershell", "elvish"] {
            let args = CurvineArgs::try_parse_from(["curvine", "completion", shell])
                .unwrap_or_else(|e| panic!("completion {shell} should parse: {e}"));
            assert!(matches!(args.command, Some(Commands::Completion { .. })));
        }
        assert!(CurvineArgs::try_parse_from(["curvine", "completion", "tcsh"]).is_err());
        assert!(CurvineArgs::try_parse_from(["curvine", "completion"]).is_err());
    }

    #[test]
    fn completion_scripts_generate_for_every_shell() {
        use clap::ValueEnum;
        for shell in clap_complete::Shell::value_variants() {
            let mut out = Vec::new();
            write_completion(*shell, &mut out);
            let script = String::from_utf8(out).expect("completion script is UTF-8");
            assert!(!script.is_empty(), "{shell} script is empty");
            // Match whole words so sibling names such as `fsck` and `umount`
            // cannot satisfy the checks for `fs` and `mount`.
            let words: std::collections::HashSet<&str> =
                script.split(|c: char| !c.is_ascii_alphanumeric()).collect();
            assert!(words.contains("cv"), "{shell} script does not mention cv");
            for sub in ["fs", "report", "mount", "completion"] {
                assert!(
                    words.contains(sub),
                    "{shell} script misses subcommand {sub}"
                );
            }
        }
    }

    #[test]
    fn mount_accepts_config_without_conf_short_option_collision() {
        CurvineArgs::command().debug_assert();
        let args = CurvineArgs::try_parse_from([
            "curvine",
            "--conf",
            "curvine-cluster.toml",
            "mount",
            "s3://bucket/path",
            "/bucket/path",
            "-c",
            "s3.endpoint_url=http://127.0.0.1:9000",
        ])
        .expect("mount config should use -c while cluster config uses --conf");

        assert!(matches!(args.command, Some(Commands::Mount(_))));
    }

    #[test]
    fn cli_conf_disables_client_heartbeat() {
        let conf = ClusterConf::default();
        assert!(conf.client.heartbeat_interval_ms > 0);

        for argv in [
            vec!["curvine", "fs", "ls", "/"],
            vec!["curvine", "fs", "mkdir", "/dir"],
            vec!["curvine", "fsck", "/data"],
        ] {
            let args = CurvineArgs::try_parse_from(argv.clone()).expect("CLI args should parse");
            let conf = prepare_cli_conf(conf.clone(), args.command.as_ref());
            assert_eq!(
                conf.client.heartbeat_interval_ms, 0,
                "{argv:?} should disable the client heartbeat"
            );
        }
    }

    #[test]
    fn writer_commands_keep_client_heartbeat() {
        let mut configured = ClusterConf::default();
        configured.client.heartbeat_interval_ms = 5_000;
        assert!(configured.client.heartbeat_interval_ms > 0);

        for argv in [
            vec!["curvine", "fs", "put", "local", "/remote"],
            vec!["curvine", "fs", "touch", "/remote"],
            vec!["curvine", "bench"],
        ] {
            let args = CurvineArgs::try_parse_from(argv.clone()).expect("CLI args should parse");
            let defaults = prepare_cli_conf(ClusterConf::default(), args.command.as_ref());
            assert!(
                defaults.client.heartbeat_interval_ms > 0,
                "{argv:?} must keep the default heartbeat"
            );
            let explicit = prepare_cli_conf(configured.clone(), args.command.as_ref());
            assert_eq!(
                explicit.client.heartbeat_interval_ms, 5_000,
                "{argv:?} must keep the configured heartbeat"
            );
        }
    }
}
