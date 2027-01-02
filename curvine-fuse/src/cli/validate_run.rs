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

use crate::cli::ValidateConfigArgs;
use curvine_config::{pipeline, validation, ClusterConf, FuseConf};
use curvine_core_error::{err_box, CommonResult};

/// Validates configuration by loading and initializing cluster settings without mounting.
///
/// Checks the original TOML for ignored FUSE keys, then validates runtime settings:
///   - `fuse.state_dir` must be a writable (or creatable) directory — hard error,
///     since a bad value fails the SIGUSR1 persist/restore path, often mid-upgrade;
///   - `fuse.state_dir` writable by other users without the sticky bit — warning
///     only: another user can delete or rename the state file before restore;
///   - `fuse.meta_cache_timeout` longer than `fuse.attr_timeout` — warning only:
///     there is no master-to-client invalidation push, so the userspace window may
///     serve metadata the kernel has already dropped.
pub fn run_validate_config(args: ValidateConfigArgs) -> CommonResult<()> {
    // Check the same bytes we load, before CLI overrides or state directory creation.
    let raw = pipeline::read_file_text(args.runtime.conf_path())?;
    let unknown = FuseConf::unrecognized_fuse_keys_from_toml(&raw)?;
    if !unknown.is_empty() {
        let keys = unknown.join(", ");
        if !args.allow_unknown {
            return err_box!(
                "unrecognized [fuse] config keys: {}. Use --allow-unknown to warn instead",
                keys
            );
        }
        eprintln!("Warning: unrecognized [fuse] config keys: {}", keys);
    }
    // The FUSE audit above also covers keys the scalar audit cannot see.
    validation::warn_unknown_keys_if(&raw, |key| !key.starts_with("fuse."));
    let conf = args
        .runtime
        .apply_to(ClusterConf::from_audited_toml(&raw)?)?;

    // (a) state_dir must be a writable directory (create if missing).
    conf.fuse.validate_state_dir()?;

    // (b) Warn when other users can delete or rename the state file in state_dir.
    // No logger exists on this path, so report on stderr like the checks below.
    if let Some(mode) = conf.fuse.state_dir_unsafe_mode() {
        eprintln!(
            "Warning: fuse.state_dir '{}' (mode {:o}) is writable by other users and has no \
             sticky bit: another user can delete or rename the hot-restart state file; use a \
             private directory or set the sticky bit",
            conf.fuse.state_dir, mode
        );
    }

    // (c) Warn when the userspace metadata window outlives the kernel attr cache.
    if let Some((window, attr_timeout)) = conf.fuse.meta_cache_window_exceeds_attr_timeout() {
        eprintln!(
            "Warning: fuse.meta_cache_timeout ({:?}) exceeds fuse.attr_timeout ({:?}): \
             user-side metadata may stay stale past the kernel's own cache window",
            window, attr_timeout
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{FuseCli, FuseSubcommand};
    use clap::Parser;
    use std::io::Write;

    // Builds ValidateConfigArgs pointing at a real config file on disk, the same
    // way the CLI does (`curvine-fuse validate-config --conf <path>`).
    fn args_for(conf_path: &str) -> ValidateConfigArgs {
        let cli = FuseCli::try_parse_from(["curvine-fuse", "validate-config", "--conf", conf_path])
            .expect("parse validate-config");
        match cli.cmd {
            Some(FuseSubcommand::ValidateConfig(args)) => args,
            _ => panic!("expected validate-config subcommand"),
        }
    }

    // Writes `body` to a uniquely named temp .toml and returns its path.
    fn write_temp_toml(tag: &str, body: &str) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("cv_validate_{}_{}.toml", tag, std::process::id()));
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(body.as_bytes()).unwrap();
        path
    }

    #[test]
    fn validate_config_ok_for_clean_conf() {
        let state_dir = std::env::temp_dir().join(format!("cv_vc_state_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state_dir);
        let body = format!(
            r#"
[fuse]
io_threads = 8
state_dir = "{}"
"#,
            state_dir.to_string_lossy()
        );
        let conf = write_temp_toml("ok", &body);

        run_validate_config(args_for(conf.to_str().unwrap())).expect("clean config must validate");
        // state_dir should have been created by the writability check.
        assert!(state_dir.is_dir());

        let _ = std::fs::remove_file(&conf);
        let _ = std::fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn validate_config_accepts_aliases_and_only_checks_unknown_keys_in_fuse() {
        let conf = write_temp_toml(
            "aliases",
            "[fuse]\nmnt_per_task = 2\nattr_timeout_ms = 1000\n[worker]\nother_key = true\n",
        );
        run_validate_config(args_for(conf.to_str().unwrap())).unwrap();
        let _ = std::fs::remove_file(conf);
    }

    #[test]
    fn allow_unknown_still_rejects_invalid_values() {
        let conf = write_temp_toml("bad_type", "[fuse]\nio_threads = false\n");
        let mut args = args_for(conf.to_str().unwrap());
        args.allow_unknown = true;
        run_validate_config(args).expect_err("a known field must still have the correct type");
        let _ = std::fs::remove_file(conf);
    }

    #[test]
    fn validate_config_errors_when_config_file_is_missing() {
        let conf =
            std::env::temp_dir().join(format!("cv_validate_missing_{}.toml", std::process::id()));
        let _ = std::fs::remove_file(&conf);

        run_validate_config(args_for(conf.to_str().unwrap()))
            .expect_err("missing config file must fail validation");
    }

    #[test]
    fn validate_config_errors_when_toml_is_invalid() {
        let conf = write_temp_toml("invalid", "[fuse\nio_threads = 8\n");

        run_validate_config(args_for(conf.to_str().unwrap()))
            .expect_err("invalid TOML must fail validation");

        let _ = std::fs::remove_file(&conf);
    }

    #[test]
    fn validate_config_errors_when_state_dir_is_a_file() {
        // Point state_dir at an existing regular file → hard error.
        let file = std::env::temp_dir().join(format!("cv_vc_notdir_{}", std::process::id()));
        std::fs::write(&file, b"x").unwrap();
        let body = format!(
            r#"
[fuse]
io_threads = 8
state_dir = "{}"
"#,
            file.to_string_lossy()
        );
        let conf = write_temp_toml("notdir", &body);

        let err = run_validate_config(args_for(conf.to_str().unwrap()))
            .expect_err("non-directory state_dir must fail");
        assert!(
            err.to_string().contains("is not a directory"),
            "unexpected error: {}",
            err
        );

        let _ = std::fs::remove_file(&conf);
        let _ = std::fs::remove_file(&file);
    }

    #[test]
    fn validate_config_rejects_unknown_keys_unless_explicitly_allowed() {
        let state_dir = std::env::temp_dir().join(format!("cv_vc_warn_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state_dir);
        let body = format!(
            r#"
[fuse]
io_threads = 8
state_dir = "{}"
direct_iox = true
fuse_optz = ["ro"]
"#,
            state_dir.to_string_lossy()
        );
        let conf = write_temp_toml("warn", &body);

        let mut args = args_for(conf.to_str().unwrap());
        let err = run_validate_config(args.clone()).unwrap_err().to_string();
        assert!(
            err.contains("direct_iox") && err.contains("fuse_optz"),
            "{err}"
        );
        assert!(
            !state_dir.exists(),
            "invalid config must not create state_dir"
        );

        args.allow_unknown = true;
        run_validate_config(args).expect("compatibility mode should warn and continue");
        assert!(state_dir.is_dir());

        let _ = std::fs::remove_file(&conf);
        let _ = std::fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn validate_config_ok_but_warns_on_shared_state_dir() {
        // An other-writable state_dir without the sticky bit is a warning, not an
        // error: existing shared directories keep working.
        use std::os::unix::fs::PermissionsExt;

        let state_dir = std::env::temp_dir().join(format!("cv_vc_shared_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state_dir);
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        let body = format!(
            r#"
[fuse]
io_threads = 8
state_dir = "{}"
"#,
            state_dir.to_string_lossy()
        );
        let conf = write_temp_toml("shared", &body);

        run_validate_config(args_for(conf.to_str().unwrap()))
            .expect("shared state_dir must warn, not fail");

        let _ = std::fs::remove_file(&conf);
        let _ = std::fs::remove_dir_all(&state_dir);
    }
}
