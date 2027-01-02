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

use std::fs;
use std::process::Command;

#[test]
fn allow_unknown_warns_once_per_fuse_key_and_keeps_other_warnings() {
    let dir = std::env::temp_dir().join(format!("cv_validate_warnings_{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let path = dir.join("cluster.toml");
    fs::write(
        &path,
        format!(
            r#"[fuse]
state_dir = "{}"
direct_iox = true
fuse_optz = ["ro"]
[fuse.log]
levell = "info"
[worker]
other_key = true
"#,
            dir.display()
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_curvine-fuse"))
        .args(["validate-config", "--allow-unknown", "--conf"])
        .arg(&path)
        .output()
        .unwrap();
    fs::remove_file(path).unwrap();
    fs::remove_dir(dir).unwrap();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    for key in ["direct_iox", "fuse_optz", "log.levell", "worker.other_key"] {
        assert_eq!(stderr.matches(key).count(), 1, "{key}: {stderr}");
    }
}
