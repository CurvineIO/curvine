// Copyright 2026 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![recursion_limit = "256"]

use clap::Parser;
use curvine_cli::cmds::FsCommand;
use curvine_client::unified::UnifiedFileSystem;
use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_runtime::common::Logger;
use curvine_runtime::runtime::RpcRuntime;
use curvine_tests::Testing;
use std::process::{Command, Output};
use std::sync::Arc;

const CHILD_MODE: &str = "CURVINE_CLI_RECURSIVE_LS_CHILD";

fn child_main() -> CommonResult<()> {
    let conf_path = std::env::var("CURVINE_CONF_FILE")?;
    let conf = ClusterConf::from(conf_path)?;
    Logger::init(conf.cli.log.clone());

    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = UnifiedFileSystem::with_rt(conf, rt.clone())?;
    let args: Vec<_> = std::env::args().skip(1).collect();
    let command = FsCommand::try_parse_from(args)?;
    rt.block_on(command.execute(fs))
}

fn run_child(testing: &Testing, args: &[&str]) -> Output {
    Command::new(std::env::current_exe().expect("current exe"))
        .env(CHILD_MODE, "1")
        .env("CURVINE_CONF_FILE", testing.active_conf_path())
        .args(args)
        .output()
        .expect("run CLI child")
}

fn test_recursive_ls_lists_the_first_level_directories() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| conf.cli.log.log_dir = "stderr".to_string())
        .build()?;
    let _cluster = testing.start_cluster()?;

    let base = format!("/cli-recursive-ls-{}", std::process::id());
    let nested = format!("{base}/a/b");
    let nested_file = format!("{base}/a/aa");
    let top_file = format!("{base}/f");

    for args in [
        vec!["fs", "mkdir", "-p", nested.as_str()],
        vec!["fs", "touch", nested_file.as_str()],
        vec!["fs", "touch", top_file.as_str()],
    ] {
        let output = run_child(&testing, &args);
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    for args in [
        vec!["fs", "ls", "-R", base.as_str()],
        vec!["fs", "ls", "-C", "-R", base.as_str()],
    ] {
        let output = run_child(&testing, &args);
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        for expected in [
            format!("{base}/a\n"),
            format!("{nested_file}\n"),
            format!("{nested}\n"),
            format!("{top_file}\n"),
        ] {
            assert!(
                stdout.contains(&expected),
                "{args:?} missing {expected:?} in stdout:\n{stdout}"
            );
        }
    }

    Ok(())
}

fn test_escaped_literal_ls() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| conf.cli.log.log_dir = "stderr".to_string())
        .build()?;
    let _cluster = testing.start_cluster()?;

    let base = format!("/cli-escape-ls-{}", std::process::id());
    let file = format!("{base}/run[1]");

    for args in [
        vec!["fs", "mkdir", "-p", base.as_str()],
        vec!["fs", "touch", file.as_str()],
    ] {
        let output = run_child(&testing, &args);
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    // The shell-visible spelling of the file quotes the `[` and `]`.
    let escaped = format!("{base}/run\\[1\\]");
    for args in [
        vec!["fs", "ls", base.as_str()],
        vec!["fs", "ls", escaped.as_str()],
        vec!["fs", "ls", "-d", escaped.as_str()],
    ] {
        let output = run_child(&testing, &args);
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("run[1]"),
            "{args:?} missing run[1] in stdout:\n{stdout}"
        );
    }

    Ok(())
}

fn main() {
    let result = if std::env::var_os(CHILD_MODE).is_some() {
        child_main()
    } else {
        test_recursive_ls_lists_the_first_level_directories()
            .and_then(|()| test_escaped_literal_ls())
    };

    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
