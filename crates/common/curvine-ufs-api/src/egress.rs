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

//! The cluster's shared egress, as far as a UFS adapter is concerned: which
//! mounts send their requests through it, and how many of those requests had
//! to be retried.
//!
//! The retry layer of a UFS adapter hides a refused connection, a reset, a
//! timeout or a throttling response from its caller. Whoever sizes the load on
//! the egress still needs to know they happened: for an egress or an object
//! store at its limit, retries are the only signal there is.

use std::sync::atomic::{AtomicU64, Ordering};

/// Mount property naming the egress a mount's UFS traffic leaves through.
/// There is one shared egress: [`EGRESS_GROUP_NONE`] takes the mount out of
/// it, any other name puts it in whatever its scheme is.
pub const EGRESS_GROUP_PROPERTY: &str = "transfer.egress_group";
/// The mount's UFS is reached without crossing the shared egress (an object
/// store in the same data centre).
pub const EGRESS_GROUP_NONE: &str = "none";

/// Whether requests to a UFS cross the shared egress. By default every UFS
/// does unless it is a local path (`local`); the mount property decides
/// otherwise in both directions.
pub fn ufs_crosses_egress(local: bool, group: Option<&str>) -> bool {
    match group.map(str::trim).filter(|group| !group.is_empty()) {
        Some(group) => !group.eq_ignore_ascii_case(EGRESS_GROUP_NONE),
        None => !local,
    }
}

static EGRESS_RETRIES: AtomicU64 = AtomicU64::new(0);

/// Called by a UFS adapter every time it retries a request that crosses the
/// shared egress.
pub fn record_egress_retry() {
    EGRESS_RETRIES.fetch_add(1, Ordering::Relaxed);
}

/// Retried requests across the shared egress since the process started.
pub fn egress_retries_total() -> u64 {
    EGRESS_RETRIES.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_mount_property_overrides_the_scheme_both_ways() {
        assert!(ufs_crosses_egress(false, None));
        assert!(!ufs_crosses_egress(true, None));
        assert!(!ufs_crosses_egress(false, Some(" None ")));
        assert!(ufs_crosses_egress(true, Some("default")));
        assert!(!ufs_crosses_egress(true, Some(" ")));
    }
}
