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

//! Unified configuration validation.
//!
//! Two complementary layers:
//!
//! 1. [`ConfValidate`] — per-section hard validation + derived-field
//!    initialization. Implementations delegate to the section's existing
//!    `init()` so there is exactly one source of truth for the rules; the
//!    trait gives the pipeline a uniform hook and gives future hot-reload code
//!    a single entry point to re-validate a section before swapping it in.
//!
//! 2. Unknown-key audit ([`audit_unknown_keys`]) — `ClusterConf` is
//!    `#[serde(default)]` without `deny_unknown_fields`, so a misspelled TOML
//!    key is silently dropped at load time.
//!
//!    The audit is EMPIRICAL: each candidate key path is individually probed
//!    by replacing its scalar value with an empty TOML table and attempting a
//!    real deserialization of the mutated document. A consumed scalar key
//!    (canonical, aliased, `Option`, or `skip_serializing`-only) makes the probe
//!    fail with a type error; an ignored key lets it succeed and is reported as
//!    unknown.
//!    This derives acceptance from actual serde behavior, so it cannot produce
//!    the false positives a serialized-default schema would (it cannot see
//!    aliases or `skip_serializing`-only fields).
//!
//!    Known gap: keys inside arrays of tables (`[[worker.spdk_disk.targets]]`)
//!    are not audited — element-level probing is deferred. Tables are walked
//!    structurally; only scalar leaves are probed, and an entirely unknown
//!    section is reported per inner leaf rather than at the section root.

use crate::cluster_conf::ClusterConf;
use crate::{ClientConf, FuseConf, JobConf, JournalConf, MasterConf, MdsConf, TransferConf};
use curvine_core_error::{err_box, try_err, CommonResult};

/// Uniform validation hook over one configuration section.
pub trait ConfValidate {
    /// Hard-validates the section and initializes derived fields.
    /// Defaults to a no-op for sections without rules.
    fn validate(&mut self) -> CommonResult<()> {
        Ok(())
    }
}

/// Whole-document validation: runs every section in the historical init
/// order so the first failure names the section an operator can act on.
/// This is what the pipeline invokes as its validate stage; individual
/// sections can also be validated on their own (e.g. the transfer profile's
/// reduced set).
impl ConfValidate for ClusterConf {
    fn validate(&mut self) -> CommonResult<()> {
        // Order mirrors the historical init sequence; section errors already
        // carry their own `section.key` context, so they propagate verbatim.
        self.master.validate()?;
        self.worker.grpc.validate_legacy(true)?;
        if self.mds.enabled {
            self.mds.validate()?;
        }
        self.journal.validate()?;
        if self.master.follower_reads_enabled || self.master.follower_worker_state_enabled {
            let contact_timeout = self.journal.follower_read_contact_timeout_ms()?;
            let election_timeout = self.journal.minimum_election_timeout_ms()?;
            if contact_timeout >= election_timeout {
                return err_box!(
                    "journal follower readiness contact timeout ({}ms) must be below minimum election timeout ({}ms)",
                    contact_timeout,
                    election_timeout
                );
            }
        }
        self.client.validate()?;
        self.fuse.validate()?;
        self.job.validate()?;
        self.transfer.validate()?;
        Ok(())
    }
}

/// The MDS section only participates when enabled; `init()` rules mirror the
/// historical conditional call in the loader.
impl ConfValidate for MdsConf {
    fn validate(&mut self) -> CommonResult<()> {
        if self.enabled {
            self.init()?;
        }
        Ok(())
    }
}

impl ConfValidate for JournalConf {
    fn validate(&mut self) -> CommonResult<()> {
        if self.retain_checkpoint_num == 0 {
            return err_box!("journal.retain_checkpoint_num must be greater than zero");
        }
        if self.preflush_threshold > 100 {
            return err_box!(
                "journal.preflush_threshold must be at most 100 (got {})",
                self.preflush_threshold
            );
        }
        // A typo here would make one replay cycle issue that many raft-log
        // point reads and hold that many batches at once. Reject it at load
        // instead of booting with it; `JournalConf::MAX_UFS_REPLAY_WINDOW`
        // derives the ceiling from the transfer engine's capacity.
        if self.ufs_replay_window > JournalConf::MAX_UFS_REPLAY_WINDOW {
            return err_box!(
                "journal.ufs_replay_window must be at most {} (got {})",
                JournalConf::MAX_UFS_REPLAY_WINDOW,
                self.ufs_replay_window
            );
        }
        self.validate_snapshot_transport()?;
        Ok(())
    }
}

impl ConfValidate for ClientConf {
    fn validate(&mut self) -> CommonResult<()> {
        self.grpc.validate_legacy(false)?;
        self.init()
    }
}

impl ConfValidate for FuseConf {
    fn validate(&mut self) -> CommonResult<()> {
        self.init()
    }
}

impl ConfValidate for MasterConf {
    fn validate(&mut self) -> CommonResult<()> {
        self.grpc.validate_legacy(true)?;
        self.grpc.control_port(self.rpc_port)?;
        self.init()
    }
}

impl ConfValidate for JobConf {
    fn validate(&mut self) -> CommonResult<()> {
        self.init()?;
        Ok(())
    }
}

impl ConfValidate for TransferConf {
    fn validate(&mut self) -> CommonResult<()> {
        self.grpc.validate_legacy(true)?;
        self.grpc.control_port(self.rpc_port)?;
        self.init()?;
        Ok(())
    }
}

/// Returns sorted dotted paths (e.g. `"fuse.state_dir_typo"`) of every scalar
/// key in the raw cluster TOML that no `ClusterConf` field consumes.
///
/// See the module docs for why this is an empirical probe rather than a
/// schema comparison.
pub fn audit_unknown_keys(raw: &str) -> CommonResult<Vec<String>> {
    let doc: toml::Value = try_err!(toml::from_str(raw));
    Ok(audit_unknown_keys_in(&doc))
}

/// [`audit_unknown_keys`] over an already-parsed document.
pub fn audit_unknown_keys_in(doc: &toml::Value) -> Vec<String> {
    let mut candidates = Vec::new();
    collect_leaf_paths(doc, String::new(), &mut candidates);

    let mut unknown = Vec::new();
    for path in candidates {
        let mut mutated = doc.clone();
        if !replace_scalar_with_table(&mut mutated, &path) {
            // Unsupported leaf shape — leave it alone rather than risk a false
            // report (the audit is advisory).
            continue;
        }
        let res: Result<ClusterConf, _> = mutated.try_into();
        match res {
            // The mutated value was rejected -> the key is consumed by serde.
            Err(_) => {}
            // The mutation went unnoticed -> nothing reads this key.
            Ok(_) => unknown.push(path),
        }
    }
    unknown.sort();
    unknown
}

/// Collects dotted paths of every scalar leaf, walking tables structurally.
///
/// Arrays are deliberately not descended into (documented gap): their element
/// schemas would need per-element probing that is not worth the complexity
/// while array fields themselves remain structural nodes here.
fn collect_leaf_paths(value: &toml::Value, prefix: String, out: &mut Vec<String>) {
    match value {
        toml::Value::Table(table) => {
            for (key, child) in table {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                collect_leaf_paths(child, path, out);
            }
        }
        toml::Value::Array(_) => {
            // Documented gap: element keys inside arrays are not audited.
        }
        _ => {
            if !prefix.is_empty() {
                out.push(prefix);
            }
        }
    }
}

/// Replaces the scalar value at a dotted path with an empty table, so a
/// consumed scalar field fails its type check during the probe.
///
/// A simple string/integer swap is insufficient because flexible scalar
/// deserializers such as `ByteUnit` intentionally accept both representations.
/// A table is outside the accepted representation of the scalar leaves audited
/// here, while serde still ignores it when the key itself is unknown.
fn replace_scalar_with_table(doc: &mut toml::Value, path: &str) -> bool {
    let segments: Vec<&str> = path.split('.').collect();
    let mut node = doc;
    for seg in segments.iter().take(segments.len() - 1) {
        node = match node.get_mut(*seg) {
            Some(v) => v,
            None => return false,
        };
    }
    let last = *segments.last().expect("non-empty path");
    if node.get(last).is_none() {
        return false;
    }
    let replacement = toml::Value::Table(Default::default());
    crate::pipeline::set_dotted(node, last, replacement).is_ok()
}

/// The former gRPC block stream settings are invalid with ORPC data transfer.
pub fn reject_obsolete_grpc_data_options(client: &toml::Value) -> CommonResult<()> {
    for name in ["read_pipeline_window", "write_pipeline_window"] {
        if client.get(name).is_some() {
            return err_box!(
                "remove client.{name}: ORPC data transfer uses the upstream read and write buffering settings"
            );
        }
    }
    Ok(())
}

/// Loads-time convenience: prints one stderr warning per unknown key. Warnings
/// (not errors) keep forward/backward compatibility across versions — newer
/// binaries reading older files and vice versa must not fail to start.
pub fn warn_unknown_keys(raw: &str) {
    match audit_unknown_keys(raw) {
        Ok(keys) if !keys.is_empty() => {
            for key in &keys {
                eprintln!(
                    "[WARN] unrecognized config key '{}' — possible typo or a \
                     deprecated/renamed setting; verify it is still valid",
                    key
                );
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn clean_document_has_no_unknown_keys() {
        let raw = r#"
            net_interface = ""
            [master]
            hostname = "m1"
            [master.compatibility]
            mode = "diagnose"
            [fuse]
            mnt_path = "/mnt/curvine"
        "#;
        assert!(audit_unknown_keys(raw).unwrap().is_empty());
    }

    #[test]
    fn grpc_sections_are_recognized_and_deserialized() {
        let raw = r#"
            [worker.grpc]
            tls_enabled = true
            server_cert_path = "/tls/server.crt"
            server_key_path = "/tls/server.key"
            require_client_auth = true
            client_ca_cert_path = "/tls/client-ca.crt"
            enable_reflection = true
            [client.grpc]
            tls_enabled = true
            ca_cert_path = "/tls/server-ca.crt"
            domain_name = "server.example"
            [journal.grpc]
            tls_enabled = true
        "#;
        assert!(audit_unknown_keys(raw).unwrap().is_empty());
        let conf: crate::ClusterConf = toml::from_str(raw).unwrap();
        assert!(conf.worker.grpc.require_client_auth);
        assert!(conf.worker.grpc.enable_reflection);
        assert_eq!(conf.worker.grpc.client_ca_cert_path, "/tls/client-ca.crt");
        assert_eq!(conf.client.grpc.domain_name, "server.example");
        assert!(conf.journal.grpc.tls_enabled);
    }

    #[test]
    fn typoed_keys_are_reported_with_dotted_paths() {
        let raw = r#"
            [fuse]
            mnt_pathh = "/mnt/x"
            io_threadz = 4
        "#;
        let unknown = audit_unknown_keys(raw).unwrap();
        assert_eq!(unknown, vec!["fuse.io_threadz", "fuse.mnt_pathh"]);
    }

    // Documented gap: keys inside arrays of tables are not audited.
    #[test]
    fn array_of_tables_internals_are_not_audited() {
        let raw = r#"
            [[worker.spdk_disk.targets]]
            trtypo = 1
        "#;
        assert!(
            audit_unknown_keys(raw).unwrap().is_empty(),
            "array internals are outside the audit scope (documented gap)"
        );
    }

    // An entirely unknown section is reported per inner leaf.
    #[test]
    fn unknown_section_leaves_are_reported() {
        let raw = r#"
            [s3_gateway_typo]
            enabled = true
            region = "us-east-1"
        "#;
        assert_eq!(
            audit_unknown_keys(raw).unwrap(),
            vec!["s3_gateway_typo.enabled", "s3_gateway_typo.region"]
        );
    }

    // A real field carrying #[serde(skip)] never takes effect and must be
    // surfaced. (attr_ttl is the skip-derived Duration; attr_ttl_ms does not
    // exist as a serde field at all.)
    #[test]
    fn serde_skipped_fields_are_reported_as_unknown() {
        let raw = r#"
            [fuse]
            attr_ttl = 5
        "#;
        assert_eq!(audit_unknown_keys(raw).unwrap(), vec!["fuse.attr_ttl"]);
    }

    // Review-requested cases: fields invisible to a serialized-default schema
    // (Option::None / skip_serializing-only) MUST stay clean — they deserialize
    // and take effect.
    #[test]
    fn option_and_skip_serializing_fields_are_not_false_positives() {
        let raw = r#"
            [fuse]
            max_readahead_kb = 1024

            [transfer]
            store_url = "sqlite:///tmp/t.db"
        "#;
        let unknown: Vec<String> = audit_unknown_keys(raw).unwrap();
        assert!(
            unknown.is_empty(),
            "Option/skip_serializing keys must be recognized: {unknown:?}"
        );
    }

    #[test]
    fn flexible_byte_unit_fields_are_not_false_positives() {
        // ByteUnit accepts both TOML strings (human-readable sizes) and
        // integers (raw bytes). The unknown-key probe must use a representation
        // outside both accepted forms.
        let raw = r#"
            [master.rocksdb]
            block_cache_size = "64MB"
        "#;
        let unknown = audit_unknown_keys(raw).unwrap();
        assert!(
            unknown.is_empty(),
            "ByteUnit keys must be recognized: {unknown:?}"
        );
    }

    #[test]
    fn warn_unknown_keys_does_not_panic_on_bad_toml() {
        warn_unknown_keys("this is not = = valid toml");
    }

    // `[s3_gateway.log]` reuses `LogConf`, so its leaves must audit clean, and a
    // typo inside the new section must still be reported.
    #[test]
    fn s3_gateway_log_section_is_audited() {
        let clean = r#"
            [s3_gateway]
            listen = "0.0.0.0:9900"

            [s3_gateway.log]
            level = "debug"
            log_dir = "stdout"
            time_rotation = "daily"
        "#;
        assert!(audit_unknown_keys(clean).unwrap().is_empty());

        let typoed = r#"
            [s3_gateway.log]
            levell = "debug"
        "#;
        assert_eq!(
            audit_unknown_keys(typoed).unwrap(),
            vec!["s3_gateway.log.levell"]
        );
    }

    #[test]
    fn fuse_section_audit_matches_legacy_helper() {
        let raw = r#"
            [fuse]
            mnt_pathh = "/mnt/x"
        "#;
        let legacy = FuseConf::unrecognized_fuse_keys_from_toml(raw).unwrap();
        let generic: Vec<String> = audit_unknown_keys(raw)
            .unwrap()
            .into_iter()
            .filter(|k| k.starts_with("fuse."))
            .map(|k| k.trim_start_matches("fuse.").to_string())
            .collect();
        assert_eq!(legacy, generic);
    }

    /// Guards the shipped sample: every key documented in
    /// `etc/curvine-cluster.toml` must be recognized by `ClusterConf`, otherwise
    /// every cluster startup would warn about the example itself.
    #[test]
    fn workspace_sample_config_audits_clean() {
        let path = format!(
            "{}/../../../etc/curvine-cluster.toml",
            env!("CARGO_MANIFEST_DIR")
        );
        let raw = fs::read_to_string(&path).expect("read sample config");
        let unknown = audit_unknown_keys(&raw).expect("sample config must parse");
        assert!(
            unknown.is_empty(),
            "shipped etc/curvine-cluster.toml has unrecognized keys: {unknown:?}"
        );
    }

    #[test]
    fn follower_read_contact_deadline_is_two_heartbeats_and_below_election_timeout() {
        let mut conf = ClusterConf::default();
        conf.master.follower_reads_enabled = true;
        assert_eq!(
            conf.journal.follower_read_contact_timeout_ms().unwrap(),
            1_800
        );
        assert_eq!(conf.journal.minimum_election_timeout_ms().unwrap(), 3_000);
        conf.validate().unwrap();
    }

    #[test]
    fn enabled_follower_features_reject_contact_deadline_at_or_above_election_timeout() {
        let mut conf = ClusterConf::default();
        conf.master.follower_reads_enabled = true;
        conf.journal.raft_heartbeat_tick = 5;
        let error = conf.validate().unwrap_err().to_string();
        assert!(error.contains("follower readiness contact timeout"));

        let mut passive_state = ClusterConf::default();
        passive_state.master.follower_worker_state_enabled = true;
        passive_state.journal.raft_heartbeat_tick = 5;
        let error = passive_state.validate().unwrap_err().to_string();
        assert!(error.contains("follower readiness contact timeout"));
    }

    #[test]
    fn enabled_follower_reads_reject_zero_or_overflowed_raft_timing() {
        let mut zero_ticks = ClusterConf::default();
        zero_ticks.master.follower_reads_enabled = true;
        zero_ticks.journal.raft_heartbeat_tick = 0;
        assert!(zero_ticks
            .validate()
            .unwrap_err()
            .to_string()
            .contains("heartbeat ticks must be greater than zero"));

        let mut overflow = ClusterConf::default();
        overflow.master.follower_reads_enabled = true;
        overflow.journal.raft_tick_interval_ms = u64::MAX;
        overflow.journal.raft_heartbeat_tick = 2;
        assert!(overflow
            .validate()
            .unwrap_err()
            .to_string()
            .contains("contact timeout overflows"));
    }

    #[test]
    fn transfer_mode_validation_is_wired_into_the_cluster_pipeline() {
        let mut embedded = ClusterConf::default();
        embedded.transfer.mode = Some(crate::TransferMode::Embedded);
        embedded.transfer.endpoints = vec!["transfer-01:9010".to_string()];
        assert!(embedded
            .validate()
            .unwrap_err()
            .to_string()
            .contains("transfer.mode=embedded cannot be combined with transfer.endpoints"));

        let mut standalone = ClusterConf::default();
        standalone.transfer.mode = Some(crate::TransferMode::Standalone);
        assert!(standalone
            .validate()
            .unwrap_err()
            .to_string()
            .contains("transfer.mode=standalone requires at least one transfer.endpoints"));
    }

    #[test]
    fn default_cluster_uses_embedded_transfer() {
        let mut conf = ClusterConf::default();
        conf.validate().unwrap();
        assert!(conf.transfer.is_embedded());
        assert!(conf.transfer.endpoints.is_empty());
    }

    #[test]
    fn zero_minimum_election_ticks_use_the_raft_election_tick_fallback() {
        let mut conf = ClusterConf::default();
        conf.master.follower_reads_enabled = true;
        conf.journal.raft_min_election_ticks = 0;
        conf.journal.raft_election_tick = 7;

        assert_eq!(conf.journal.minimum_election_timeout_ms().unwrap(), 2_100);
        conf.validate().unwrap();

        let mut too_short_fallback = ClusterConf::default();
        too_short_fallback.master.follower_reads_enabled = true;
        too_short_fallback.journal.raft_min_election_ticks = 0;
        too_short_fallback.journal.raft_election_tick = 6;
        assert!(too_short_fallback
            .validate()
            .unwrap_err()
            .to_string()
            .contains("follower readiness contact timeout"));
    }
}
