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

mod mount_manager;
mod mount_table;
mod resync;

pub use mount_manager::MountManager;
pub use mount_table::MountTable;
pub use resync::*;

/// Canonicalizes a Curvine path for storage and lookup: absolute only, `.`/`..`
/// components refused, doubled and trailing slashes collapsed.
///
/// Lives in the mount module (not the web layer) so `mount_http` and
/// `mount_manager` share one spelling without a web <-> domain import cycle.
pub(crate) fn normalize_cv_path(raw: &str) -> Result<String, String> {
    if !raw.starts_with('/') && !raw.is_empty() {
        return Err(format!("Curvine path must be absolute: {raw}"));
    }
    let mut parts = Vec::new();
    for part in raw.split('/') {
        match part {
            "" => {}
            "." | ".." => return Err(format!("path must not contain '{part}'")),
            part => parts.push(part),
        }
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

#[cfg(test)]
mod tests {
    use super::normalize_cv_path;

    #[test]
    fn normalizes_curvine_paths() {
        assert_eq!(normalize_cv_path("").unwrap(), "/");
        assert_eq!(normalize_cv_path("/").unwrap(), "/");
        assert_eq!(normalize_cv_path("/data//s3/").unwrap(), "/data/s3");
        assert_eq!(
            normalize_cv_path("/data/reports ").unwrap(),
            "/data/reports "
        );
        assert!(normalize_cv_path("data").is_err());
        assert!(normalize_cv_path("/data/../s3").is_err());
        // A `.` component would normalize to a spelling the `Path`-based
        // lookups cannot address, so it is refused like `..`.
        assert!(normalize_cv_path("/data/./s3").is_err());
    }
}
