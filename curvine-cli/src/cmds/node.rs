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

use crate::util::*;
use clap::Parser;
use curvine_client_core::file::FsClient;
use curvine_config::ClusterConf;
use curvine_core_error::{err_box, CommonResult};
use curvine_runtime::common::ByteUnit;
use reqwest::Client;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(arg_required_else_help = true)]
pub struct NodeCommand {
    /// list all nodes
    #[arg(long, short = 'l')]
    list: bool,

    /// show version distribution across all workers
    #[arg(long)]
    versions: bool,

    /// add decommission node
    #[arg(long)]
    add_decommission: bool,

    /// remove decommission node
    #[arg(long)]
    remove_decommission: bool,

    /// node list with port (format: hostname:port), comma separated for multiple nodes
    #[arg(
        last = true,
        value_delimiter = ',',
        required_if_eq("add_decommission", "true"),
        required_if_eq("remove_decommission", "true")
    )]
    nodes: Vec<String>,
}

impl NodeCommand {
    // Send HTTP GET request to master server
    async fn http_get(
        &self,
        client: Arc<FsClient>,
        conf: &ClusterConf,
        path: &str,
    ) -> CommonResult<String> {
        // Get master address and web port
        let filesystem_info = client.get_filesystem_info().await?;
        let master_parts: Vec<&str> = filesystem_info.active_master.split(':').collect();
        let master_host = master_parts[0];
        let web_port = conf.master.web_port;

        // Build complete URL
        let url = format!("http://{}:{}{}", master_host, web_port, path);

        // Create HTTP client and send request
        let http_client = match Client::builder().timeout(Duration::from_secs(30)).build() {
            Ok(client) => client,
            Err(e) => return err_box!("Failed to create HTTP client: {}", e),
        };

        let response = match http_client.get(&url).send().await {
            Ok(resp) => resp,
            Err(e) => return err_box!("Failed to send HTTP request: {}", e),
        };

        let status = response.status();
        if !status.is_success() {
            return err_box!("HTTP request failed with status: {}", status);
        }

        let body = match response.text().await {
            Ok(text) => text,
            Err(e) => return err_box!("Failed to read response body: {}", e),
        };

        Ok(body)
    }

    // Handle listing all worker nodes
    async fn handle_list(&self, client: Arc<FsClient>, conf: &ClusterConf) -> CommonResult<()> {
        // Get worker list
        let url = "/api/workers";
        let response = handle_rpc_result(self.http_get(client.clone(), conf, url)).await;

        // Parse JSON response
        let workers_map: HashMap<String, Vec<serde_json::Value>> = serde_json::from_str(&response)?;

        // Get live_workers and lost_workers
        let live_workers = workers_map.get("live_workers").cloned().unwrap_or_default();
        let lost_workers = workers_map.get("lost_workers").cloned().unwrap_or_default();

        // Print worker information
        println!("Worker Nodes:");
        println!(
            "{:<25} {:<15} {:<15} {:<15}",
            "Address", "Status", "Capacity", "Available"
        );
        println!("{}", "-".repeat(70));

        // Process live_workers
        for worker in live_workers {
            let hostname = worker["address"]["hostname"].as_str().unwrap_or("Unknown");
            let rpc_port = worker["address"]["rpc_port"].as_u64().unwrap_or(0);
            let address = format!("{hostname}:{rpc_port}");
            let status = worker["status"].as_str().unwrap_or("Unknown");
            let capacity = worker["capacity"].as_i64().unwrap_or(0);
            let available = worker["available"].as_i64().unwrap_or(0);

            println!(
                "{:<25} {:<15} {:<15} {:<15}",
                address,
                status,
                ByteUnit::byte_to_string(capacity as u64),
                ByteUnit::byte_to_string(available as u64)
            );
        }

        // Process lost_workers
        for worker in lost_workers {
            let hostname = worker["address"]["hostname"].as_str().unwrap_or("Unknown");
            let rpc_port = worker["address"]["rpc_port"].as_u64().unwrap_or(0);
            let address = format!("{hostname}:{rpc_port}");
            let status = worker["status"].as_str().unwrap_or("Unknown");
            let capacity = worker["capacity"].as_i64().unwrap_or(0);
            let available = worker["available"].as_i64().unwrap_or(0);

            println!(
                "{:<25} {:<15} {:<15} {:<15}",
                address,
                status,
                ByteUnit::byte_to_string(capacity as u64),
                ByteUnit::byte_to_string(available as u64)
            );
        }

        Ok(())
    }

    fn normalized_nodes(nodes: &[String]) -> Vec<&str> {
        nodes
            .iter()
            .flat_map(|node| node.split(','))
            .map(str::trim)
            .filter(|node| !node.is_empty())
            .collect()
    }

    // Extract hostnames from node addresses (hostname:port format)
    fn extract_hostnames(&self, nodes: &[String]) -> Vec<String> {
        Self::normalized_nodes(nodes)
            .into_iter()
            .map(|node| {
                // Split by ':' and take the first part (hostname)
                node.split(':').next().unwrap_or(node).to_string()
            })
            .collect()
    }

    // Process decommission operation results
    fn process_decommission_results(
        &self,
        result: &[String],
        requested_nodes: &[String],
        operation_type: &str,
    ) {
        if result.is_empty() {
            println!("No worker was {} decommission list", operation_type);
            return;
        }

        let DecommissionOutcome {
            successful,
            unregistered,
            failed,
        } = Self::classify_decommission_results(result, requested_nodes);

        // Print successful operations
        if !successful.is_empty() {
            println!("Successfully {} workers:", operation_type);
            for addr in &successful {
                println!("  {}", addr);
            }
            println!("Total: {} worker(s)", successful.len());
        }

        // The master records the decommission list per host, so a host with no
        // worker is accepted too. Say so: it may be a mistyped hostname.
        if !unregistered.is_empty() {
            println!(
                "Hosts {} decommission list with no registered worker:",
                operation_type
            );
            for host in &unregistered {
                println!("  {}", host);
            }
            println!("Total: {} host(s)", unregistered.len());
        }

        // Print failed operations
        if !failed.is_empty() {
            println!("Failed to {} workers:", operation_type);
            for addr in &failed {
                println!("  {}", addr);
            }
            println!("Total: {} worker(s)", failed.len());
        }
    }

    /// Splits the master's `id,address,status` entries into real workers and
    /// hosts that have none, which it reports as `-,host,status`, and collects
    /// the requested nodes that are missing from the response.
    fn classify_decommission_results(
        result: &[String],
        requested_nodes: &[String],
    ) -> DecommissionOutcome {
        let mut outcome = DecommissionOutcome::default();
        let mut answered = HashSet::new();

        for entry in result {
            let mut parts = entry.split(',');
            let (Some(id), Some(address)) = (parts.next(), parts.next()) else {
                continue;
            };
            answered.insert(address.split(':').next().unwrap_or(address));
            if id == "-" {
                outcome.unregistered.push(address.to_string());
            } else {
                outcome.successful.push(address.to_string());
            }
        }

        // Keyed by hostname, so a host requested twice is reported once.
        let requested: BTreeMap<&str, &str> = Self::normalized_nodes(requested_nodes)
            .into_iter()
            .map(|node| (node.split(':').next().unwrap_or(node), node))
            .collect();
        outcome.failed = requested
            .into_iter()
            .filter(|(host, _)| !answered.contains(host))
            .map(|(_, node)| node.to_string())
            .collect();

        outcome
    }

    // Handle adding workers to decommission list
    async fn handle_add_decommission(
        &self,
        client: Arc<FsClient>,
        conf: &ClusterConf,
    ) -> CommonResult<()> {
        // Extract hostname from hostname:port format
        let worker_hostnames = self.extract_hostnames(&self.nodes);
        if worker_hostnames.is_empty() {
            return err_box!("At least one worker node must be specified");
        }
        let workers = worker_hostnames.join(",");

        // Call add-dcm API
        let url = format!("/add-dcm?workers={}", workers);
        let response = handle_rpc_result(self.http_get(client.clone(), conf, &url)).await;

        // Parse response
        let result: Vec<String> = serde_json::from_str(&response)?;

        // Process and display results
        self.process_decommission_results(&result, &self.nodes, "added to");

        Ok(())
    }

    // Handle removing workers from decommission list
    async fn handle_remove_decommission(
        &self,
        client: Arc<FsClient>,
        conf: &ClusterConf,
    ) -> CommonResult<()> {
        // Extract hostname from hostname:port format
        let worker_hostnames = self.extract_hostnames(&self.nodes);
        if worker_hostnames.is_empty() {
            return err_box!("At least one worker node must be specified");
        }
        let workers = worker_hostnames.join(",");

        // Call remove-dcm API
        let url = format!("/remove-dcm?workers={}", workers);
        let response = handle_rpc_result(self.http_get(client.clone(), conf, &url)).await;

        // Parse response
        let result: Vec<String> = serde_json::from_str(&response)?;

        // Process and display results
        self.process_decommission_results(&result, &self.nodes, "removed from");

        Ok(())
    }

    // Handle showing version distribution across workers
    async fn handle_versions(&self, client: Arc<FsClient>, conf: &ClusterConf) -> CommonResult<()> {
        let url = "/api/workers";
        let response = handle_rpc_result(self.http_get(client.clone(), conf, url)).await;

        // Parse JSON response
        let workers_map: HashMap<String, Vec<serde_json::Value>> = serde_json::from_str(&response)?;

        let live_workers = workers_map.get("live_workers").cloned().unwrap_or_default();

        let version_counts = Self::count_worker_versions(&live_workers);

        println!("Version Distribution:");
        println!("{}", "-".repeat(40));

        let mut total: u32 = 0;
        for (version, count) in &version_counts.versions {
            println!("  {:<20}: {} worker(s)", version, count);
            total += *count;
        }

        if version_counts.legacy_count > 0 {
            println!(
                "  {:<20}: {} worker(s)",
                "legacy (no version)", version_counts.legacy_count
            );
            total += version_counts.legacy_count;
        }

        println!("{}", "-".repeat(40));
        println!("  {:<20}: {} worker(s)", "total", total);

        Ok(())
    }

    /// Count worker release-version distribution from the `/api/workers` JSON
    /// payload.
    ///
    /// Prefers the structured `component_info.release_version` reported on
    /// heartbeat (T7+); falls back to the legacy `software_version` display
    /// string. Workers with no useful version data count as `legacy_count`.
    fn count_worker_versions(workers: &[serde_json::Value]) -> VersionCounts {
        // Count version distribution: release_version (from component_info) -> count
        let mut version_counts: BTreeMap<String, u32> = BTreeMap::new();
        let mut legacy_count: u32 = 0;

        for worker in workers {
            // Prefer structured component_info.release_version (T7+). When
            // component_info is present but release_version is missing or
            // empty (partially-upgraded / malformed payloads), fall back to
            // the legacy software_version display string.
            let release_version = worker["component_info"]
                .as_object()
                .and_then(|ci| ci.get("release_version"))
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty());

            if let Some(version) = release_version {
                *version_counts.entry(version.to_string()).or_insert(0) += 1;
            } else {
                // Fall back to legacy software_version
                let sv = worker["software_version"].as_str().unwrap_or("unknown");
                if sv.is_empty() || sv == "unknown" {
                    legacy_count += 1;
                } else {
                    *version_counts
                        .entry(format!("legacy ({})", sv))
                        .or_insert(0) += 1;
                }
            }
        }

        VersionCounts {
            versions: version_counts,
            legacy_count,
        }
    }

    pub async fn execute(&self, client: Arc<FsClient>, conf: ClusterConf) -> CommonResult<()> {
        if self.versions {
            return self.handle_versions(client, &conf).await;
        }

        if self.list {
            return self.handle_list(client, &conf).await;
        }

        if self.add_decommission {
            return self.handle_add_decommission(client, &conf).await;
        }

        if self.remove_decommission {
            return self.handle_remove_decommission(client, &conf).await;
        }

        Ok(())
    }
}

/// Release-version distribution across live workers, as counted by
/// [`NodeCommand::count_worker_versions`].
#[derive(Debug, Default)]
struct DecommissionOutcome {
    /// Addresses of the workers the operation applied to.
    successful: Vec<String>,
    /// Hosts the master accepted that have no worker.
    unregistered: Vec<String>,
    /// Requested nodes the master did not report back.
    failed: Vec<String>,
}

struct VersionCounts {
    /// Map of display version -> worker count. BTreeMap keeps output stable.
    versions: BTreeMap<String, u32>,
    /// Workers with no usable version data (no structured release_version and
    /// no usable legacy software_version).
    legacy_count: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    #[test]
    fn decommission_results_separate_hosts_without_workers() {
        let outcome = NodeCommand::classify_decommission_results(
            &strings(&["1,host-a:8997,Decommission", "-,typo,Decommission"]),
            &strings(&["host-a:8997", "typo"]),
        );
        assert_eq!(outcome.successful, strings(&["host-a:8997"]));
        assert_eq!(outcome.unregistered, strings(&["typo"]));
        assert!(outcome.failed.is_empty());
    }

    #[test]
    fn decommission_results_report_unanswered_nodes_as_failed() {
        let outcome = NodeCommand::classify_decommission_results(
            &strings(&["1,host-a:8997,Live"]),
            &strings(&["host-a:8997", "host-b:8997"]),
        );
        assert_eq!(outcome.successful, strings(&["host-a:8997"]));
        assert!(outcome.unregistered.is_empty());
        assert_eq!(outcome.failed, strings(&["host-b:8997"]));
    }

    #[test]
    fn parses_comma_and_space_separated_nodes() {
        let comma = NodeCommand::try_parse_from([
            "node",
            "--add-decommission",
            "--",
            "host-a:8997,host-b:8997",
        ])
        .unwrap();
        assert_eq!(comma.nodes, strings(&["host-a:8997", "host-b:8997"]));
        assert_eq!(
            comma.extract_hostnames(&comma.nodes),
            strings(&["host-a", "host-b"])
        );

        let comma_space = NodeCommand::try_parse_from([
            "node",
            "--remove-decommission",
            "--",
            "host-a:8997,",
            "host-b:8997",
        ])
        .unwrap();
        assert_eq!(
            comma_space.extract_hostnames(&comma_space.nodes),
            strings(&["host-a", "host-b"])
        );

        let space = NodeCommand::try_parse_from([
            "node",
            "--add-decommission",
            "--",
            "host-a:8997",
            "host-b:8997",
        ])
        .unwrap();
        assert_eq!(
            space.extract_hostnames(&space.nodes),
            strings(&["host-a", "host-b"])
        );
    }

    #[test]
    fn classify_decommission_results_handles_comma_separated_entries() {
        let partial = NodeCommand::classify_decommission_results(
            &strings(&["1,host-a:8997,Decommission"]),
            &strings(&["host-a:8997,host-b:8997"]),
        );
        assert_eq!(partial.successful, strings(&["host-a:8997"]));
        assert_eq!(partial.failed, strings(&["host-b:8997"]));

        let no_ports = NodeCommand::classify_decommission_results(
            &strings(&["1,host-a:8997,Decommission", "2,host-b:8997,Decommission"]),
            &strings(&["host-a,host-b"]),
        );
        assert_eq!(
            no_ports.successful,
            strings(&["host-a:8997", "host-b:8997"])
        );
        assert!(no_ports.failed.is_empty());
    }

    fn worker_with_component_info(version: &str) -> serde_json::Value {
        serde_json::json!({
            "address": {"hostname": "worker-host", "rpc_port": 1234},
            "status": "Live",
            "software_version": "0.0.0-old",
            "component_info": {
                "component": "worker",
                "release_version": version,
                "protocol_version": 1
            }
        })
    }

    fn worker_with_legacy_software_version(version: &str) -> serde_json::Value {
        serde_json::json!({
            "address": {"hostname": "worker-host", "rpc_port": 1234},
            "status": "Live",
            "software_version": version
        })
    }

    #[test]
    fn count_worker_versions_prefers_structured_component_info() {
        let workers = vec![
            worker_with_component_info("0.4.0-alpha"),
            worker_with_component_info("0.4.0-alpha"),
            worker_with_component_info("0.4.0-beta"),
        ];

        let counts = NodeCommand::count_worker_versions(&workers);

        assert_eq!(counts.versions.get("0.4.0-alpha"), Some(&2));
        assert_eq!(counts.versions.get("0.4.0-beta"), Some(&1));
        assert_eq!(counts.legacy_count, 0);
    }

    #[test]
    fn count_worker_versions_falls_back_to_legacy_software_version() {
        let workers = vec![
            worker_with_legacy_software_version("0.3.0-test"),
            worker_with_legacy_software_version("0.3.0-test"),
            worker_with_legacy_software_version("unknown"),
        ];

        let counts = NodeCommand::count_worker_versions(&workers);

        assert_eq!(counts.versions.get("legacy (0.3.0-test)"), Some(&2));
        assert_eq!(counts.legacy_count, 1);
    }

    #[test]
    fn count_worker_versions_falls_back_when_component_info_lacks_release_version() {
        // component_info present but without a usable release_version must
        // fall back to the legacy software_version display string instead of
        // counting the worker as legacy.
        let workers = vec![
            serde_json::json!({
                "address": {"hostname": "worker-host", "rpc_port": 1234},
                "status": "Live",
                "software_version": "0.2.0-test",
                "component_info": {}
            }),
            serde_json::json!({
                "address": {"hostname": "worker-host2", "rpc_port": 1235},
                "status": "Live",
                "software_version": "0.2.0-test",
                "component_info": {"component": "worker", "release_version": ""}
            }),
        ];

        let counts = NodeCommand::count_worker_versions(&workers);

        assert_eq!(counts.versions.get("legacy (0.2.0-test)"), Some(&2));
        assert_eq!(counts.legacy_count, 0);
    }

    #[test]
    fn count_worker_versions_counts_legacy_when_no_version_data_at_all() {
        // component_info present but release_version unusable, and no legacy
        // software_version either -> legacy.
        let workers = vec![serde_json::json!({
            "address": {"hostname": "worker-host", "rpc_port": 1234},
            "status": "Live",
            "component_info": {"component": "worker", "release_version": ""}
        })];

        let counts = NodeCommand::count_worker_versions(&workers);

        assert!(counts.versions.is_empty());
        assert_eq!(counts.legacy_count, 1);
    }
}
