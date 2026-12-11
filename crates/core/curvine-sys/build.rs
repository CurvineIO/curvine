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

use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs, str};

fn main() {
    emit_git_rerun_if_changed();
    println!("cargo:rerun-if-env-changed=BUILD_VERSION");

    let base = env::var("OUT_DIR").unwrap_or_else(|_| ".".to_string());
    let ver_file = format!("{}/version.rs", base);
    let commit = get_git_head_commit();
    let build_version = env::var("BUILD_VERSION").ok().filter(|v| !v.is_empty());
    // Release version: the number reported by every component and compared by
    // the compatibility checks. BUILD_VERSION (release CI) wins; otherwise the
    // Cargo workspace version applies. This is the ONLY place a component may
    // take its version from — `env!("CARGO_PKG_VERSION")` bypasses
    // BUILD_VERSION and reports a stale workspace number in released binaries.
    let pkg_version = build_version
        .clone()
        .unwrap_or_else(|| env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "unknown".to_string()));
    let git_tag = get_git_tag();
    let git_branch = get_git_branch();
    let git_describe = get_git_describe();

    // Build the source info: prefer tag over branch
    let source_info = if is_known(&git_tag) {
        format!("tag: {}", git_tag)
    } else if is_known(&git_branch) {
        format!("branch: {}", git_branch)
    } else {
        String::new()
    };

    // Full version string shown by `--version` and written to the startup logs.
    // It always carries the commit the build came from — including release
    // builds, where BUILD_VERSION replaces only the release number, not the
    // build identity.
    let full_version = if is_known(&commit) {
        if source_info.is_empty() {
            format!("{} (commit: {})", pkg_version, commit)
        } else {
            format!("{} (commit: {}, {})", pkg_version, commit, source_info)
        }
    } else {
        pkg_version.clone()
    };

    let version_content = format!(
        r#"/// Git commit ID (short)
pub static GIT_VERSION: &str = "{}";

/// Release version: BUILD_VERSION when provided, else the Cargo workspace
/// version. Clean semver, parsed by the compatibility checks.
pub static PKG_VERSION: &str = "{}";

/// Git tag (if built from a tag)
pub static GIT_TAG: &str = "{}";

/// Git branch (if not built from a tag)
pub static GIT_BRANCH: &str = "{}";

/// Full version string (`<release version> (commit: <sha>[, tag|branch])`).
/// This is what every component prints for `--version`.
pub static VERSION: &str = "{}";

/// Raw `git describe --tags --always --dirty` output captured at build time.
pub static GIT_DESCRIBE: &str = "{}";
"#,
        commit, pkg_version, git_tag, git_branch, full_version, git_describe
    );

    fs::write(ver_file, version_content).unwrap();
}

/// Tell Cargo to re-run this build script when Git HEAD (or the branch it
/// points at) changes. Uses `git rev-parse --git-path` so git worktrees work
/// (literal `.git/HEAD` is a file there, not a directory).
fn emit_git_rerun_if_changed() {
    let Some(head_path) = git_path("HEAD") else {
        return;
    };
    println!("cargo:rerun-if-changed={}", head_path.display());

    if let Ok(contents) = fs::read_to_string(&head_path) {
        if let Some(git_ref) = contents.strip_prefix("ref: ") {
            let git_ref = git_ref.trim();
            // A packed branch has no loose file; its tip updates land in
            // packed-refs, which is watched below. The first commit after
            // packing creates a loose ref instead, so fall back to the
            // nearest existing ancestor directory to notice that creation.
            if let Some(ref_path) = git_path(git_ref) {
                watch_ref(&ref_path);
            }
        }
    }

    // After `git pack-refs`, the loose ref may be absent and tip updates only
    // touch packed-refs; watch it so incremental builds still refresh VERSION.
    if let Some(packed_refs) = git_path("packed-refs") {
        watch_if_exists(&packed_refs);
    }

    // `GIT_DESCRIBE` also depends on tags. Loose tags are not covered by the
    // HEAD/packed-refs watches: creating, moving, or deleting a local tag
    // changes `git describe` output without touching those files. Watch the
    // `refs/tags` directory (mtime covers create/move/delete) and every
    // currently loose tag file (covers `git tag -f` content rewrites). Tags
    // stored in packed-refs have no loose file and are covered by the
    // packed-refs watch above.
    if let Some(tags_dir) = git_path("refs/tags") {
        if tags_dir.is_dir() {
            println!("cargo:rerun-if-changed={}", tags_dir.display());
            for tag_path in list_loose_tag_files(&tags_dir) {
                println!("cargo:rerun-if-changed={}", tag_path.display());
            }
        } else if let Some(refs_dir) = git_path("refs") {
            // No tags yet: watch the parent so creating refs/tags is noticed.
            watch_if_exists(&refs_dir);
        }
    }
}

/// Watch a loose ref directly, or the nearest existing ancestor directory when
/// the ref is packed and has no loose file yet. Watching the ancestor is what
/// makes a later commit that materializes the loose ref trigger a rebuild.
fn watch_ref(path: &Path) {
    if path.exists() {
        println!("cargo:rerun-if-changed={}", path.display());
        return;
    }
    let mut ancestor = path.parent();
    while let Some(dir) = ancestor {
        if dir.is_dir() {
            println!("cargo:rerun-if-changed={}", dir.display());
            return;
        }
        ancestor = dir.parent();
    }
}

/// Emit `rerun-if-changed` only for paths that exist. Cargo treats a missing
/// path as permanently stale, so watching a ref that lives in packed-refs (or
/// a packed-refs file that was never created) would rebuild the workspace on
/// every invocation.
fn watch_if_exists(path: &Path) {
    if path.exists() {
        println!("cargo:rerun-if-changed={}", path.display());
    }
}

/// Absolute paths of the loose tag files under `refs/tags`, recursing into
/// namespaces such as `release/v1.0`. Packed tags have no file and are
/// intentionally absent.
fn list_loose_tag_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

/// True when a git probe produced a usable value (`unknown`/empty means the
/// probe did not run, e.g. a source tree without git).
fn is_known(value: &str) -> bool {
    !value.is_empty() && value != "unknown"
}

fn git_path(path: &str) -> Option<PathBuf> {
    let output = Command::new("git")
        .args(["rev-parse", "--git-path", path])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let raw = str::from_utf8(&output.stdout).ok()?.trim();
    if raw.is_empty() {
        return None;
    }
    let path = Path::new(raw);
    if path.is_absolute() {
        Some(path.to_path_buf())
    } else {
        // `git rev-parse --git-path` may return a cwd-relative path; resolve
        // against the package directory so Cargo can watch it reliably.
        let manifest_dir = env::var_os("CARGO_MANIFEST_DIR")?;
        Some(PathBuf::from(manifest_dir).join(path))
    }
}

fn get_git_head_commit() -> String {
    run_git_command(&["rev-parse", "--short", "HEAD"])
}

fn get_git_tag() -> String {
    // Try to get exact tag at HEAD
    let tag = run_git_command(&["describe", "--tags", "--exact-match", "HEAD"]);
    if !tag.is_empty() && tag != "unknown" {
        return tag;
    }
    String::new()
}

fn get_git_branch() -> String {
    let branch = run_git_command(&["rev-parse", "--abbrev-ref", "HEAD"]);
    // Skip if it's HEAD (detached HEAD state, like in CI)
    if branch == "HEAD" {
        return String::new();
    }
    branch
}

fn get_git_describe() -> String {
    // Prefer annotated tags, fall back to the short commit when no tag exists,
    // and append `-dirty` when the working tree has uncommitted changes.
    run_git_command(&["describe", "--tags", "--always", "--dirty"])
}

fn run_git_command(args: &[&str]) -> String {
    let output = Command::new("git").args(args).output();

    if let Ok(v) = output {
        if v.status.success() {
            return str::from_utf8(&v.stdout)
                .unwrap_or("unknown")
                .trim()
                .to_string();
        }
    }
    "unknown".to_string()
}
