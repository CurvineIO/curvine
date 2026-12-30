//  Copyright 2025 OPPO.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use crate::common::Utils;
use crate::CommonResult;
use log::info;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};

pub struct CommonUtils;

impl CommonUtils {
    pub const JOB_ID_PREFIX: &'static str = "job_";

    pub fn create_job_id(source: impl AsRef<str>) -> String {
        format!("{}{}", Self::JOB_ID_PREFIX, Utils::md5(source))
    }

    /// Resolve the executable path used to spawn a reload successor.
    ///
    /// On Linux, replacing or unlinking the running binary makes
    /// `/proc/self/exe` report `"<path> (deleted)"`. Executing that literal
    /// path fails with ENOENT, so prefer the replacement binary at the
    /// original path when it exists (#2664). If there is no replacement, keep
    /// the original path so the caller fails cleanly and unmounts.
    fn resolve_reload_executable(path: PathBuf) -> PathBuf {
        #[cfg(target_os = "linux")]
        {
            if let Some(raw) = path.to_str() {
                if let Some(stripped) = raw.strip_suffix(" (deleted)") {
                    let replacement = PathBuf::from(stripped);
                    if replacement.exists() {
                        return replacement;
                    }
                }
            }
        }
        path
    }

    pub fn reload_param(env: HashMap<String, String>) -> CommonResult<()> {
        let exe_path = std::env::current_exe()
            .map_err(|e| err_msg!("failed to get current executable path: {}", e))?;
        let exe_path = Self::resolve_reload_executable(exe_path);
        let args: Vec<String> = std::env::args().collect();

        info!(
            "reloading: executing {:?} with args: {:?}",
            exe_path,
            &args[1..]
        );

        let mut cmd = Command::new(&exe_path);
        cmd.args(&args[1..]);
        cmd.stdin(Stdio::inherit());
        cmd.stdout(Stdio::inherit());
        cmd.stderr(Stdio::inherit());

        for (k, v) in env.clone() {
            cmd.env(k, v);
        }

        let _child = cmd
            .spawn()
            .map_err(|e| err_msg!("Failed to spawn new process: {}", e))?;

        info!("reload: new process spawned successfully");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CommonUtils;
    use std::path::PathBuf;

    fn temp_bin(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "curvine-reload-exe-{name}-{}-{}",
            std::process::id(),
            crate::common::Utils::rand_id()
        ))
    }

    #[test]
    fn regular_executable_path_is_unchanged() {
        let path = temp_bin("plain");
        assert_eq!(CommonUtils::resolve_reload_executable(path.clone()), path);
    }

    #[test]
    fn deleted_suffix_prefers_existing_replacement_binary() {
        let replacement = temp_bin("replaced");
        std::fs::write(&replacement, b"new binary").unwrap();
        let reported = PathBuf::from(format!("{} (deleted)", replacement.display()));

        let resolved = CommonUtils::resolve_reload_executable(reported);

        assert_eq!(resolved, replacement);
        std::fs::remove_file(&replacement).unwrap();
    }

    #[test]
    fn deleted_suffix_without_replacement_stays_deleted_path() {
        let missing = temp_bin("gone");
        let reported = PathBuf::from(format!("{} (deleted)", missing.display()));

        let resolved = CommonUtils::resolve_reload_executable(reported.clone());

        assert_eq!(resolved, reported);
    }
}
