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

//! Link the checkout identity once, at the application or SDK boundary.
//! Library callers have no startup hook. The linker makes the same metadata
//! available to version reporting and handshakes before any code runs.

pub use curvine_sys::version;

#[linkme::distributed_slice(version::GIT_INFO)]
static BUILD: version::GitInfo = version::GitInfo {
    commit: env!("CURVINE_GIT_COMMIT"),
    tag: env!("CURVINE_GIT_TAG"),
    branch: env!("CURVINE_GIT_BRANCH"),
    describe: env!("CURVINE_GIT_DESCRIBE"),
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_describe_captured_at_build_time_is_parseable() {
        if BUILD.describe == "unknown" {
            assert_eq!(version::git_describe_version().to_string(), "0.0.0-dev");
        } else {
            let parsed = version::ReleaseVersion::from_git_describe(BUILD.describe)
                .expect("expected a release tag or a commit hash");
            assert_eq!(version::git_describe_version(), parsed);
        }
    }

    #[test]
    fn linked_identity_reaches_component_reports() {
        assert_eq!(version::git_info(), &BUILD);
        let component = version::component_version("client");
        assert_eq!(component.git_commit, BUILD.commit);
        assert_eq!(component.git_tag, BUILD.tag);
        assert_eq!(component.git_branch, BUILD.branch);
        assert_eq!(version::git_describe(), BUILD.describe);
        assert_eq!(component.display_version(), version::full_version());
        assert!(version::full_version().starts_with(version::PKG_VERSION));
        if BUILD.commit != "unknown" {
            assert!(version::full_version().contains(&format!("commit: {}", BUILD.commit)));
        }
    }
}
