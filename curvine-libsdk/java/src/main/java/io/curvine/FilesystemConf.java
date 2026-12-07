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

package io.curvine;

import org.apache.hadoop.conf.Configuration;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.InetAddress;
import java.util.Set;

public class FilesystemConf {
    // Master address list
    public String master_addrs;
    public String client_hostname;
    public int io_threads = 16;
    public int worker_threads = Math.max(16, 2 * Runtime.getRuntime().availableProcessors());
    public int replicas = 1;
    public String block_size = "128MB";
    public boolean short_circuit = true;
    // Delete permanently instead of moving entries into the master's recycle
    // bin. Default false: deletes follow master trash_enabled and stay
    // restorable.
    public boolean skip_trash = false;

    public String write_chunk_size = "128KB";
    public int write_chunk_num = 8;
    // Maximum ready chunks per remote write RPC. One sends each chunk separately.
    public int write_batch_chunks = 1;

    public String read_chunk_size = "128KB";
    public int read_chunk_num = 8;
    // Chunk requests kept in flight per remote block read; 1 sends one at a time.
    public int read_pipeline_depth = 1;
    public int read_parallel = 1;
    public String read_slice_size = "0";

    public int max_cache_block_handles = 10;

    public String storage_type = "disk";
    public String ttl_ms = "0";
    public String ttl_action = "none";

    // Set up the customer service retry policy
    public long conn_retry_max_duration_ms = 60 * 1000;
    public long conn_retry_min_sleep_ms = 100;
    public long conn_retry_max_sleep_ms = 2 * 1000;

    // rpc requests retry policy.
    public long rpc_retry_max_duration_ms = 60 * 1000;
    public long rpc_retry_min_sleep_ms = 100;
    public long rpc_retry_max_sleep_ms = 3 * 1000;

    // Whether to close the idle rpc connection.
    public boolean rpc_close_idle = true;

    //Configuration of timeout for a request.
    public long conn_timeout_ms = 30 * 1000;
    public long rpc_timeout_ms = 120 * 1000;
    // One fixed deadline for the data path, mirroring
    // ClientConf::DEFAULT_DATA_TIMEOUT_MS (300s). The writer buffer handshake is
    // bounded by it, and that handshake must outlast a Complete/Flush that drains
    // the queued writes and then retries the master through a failover
    // (rpc_timeout_ms + rpc_retry_max_duration_ms = 240s), otherwise a
    // slow-but-healthy closeWriter is reported as failed (#1908).
    public long data_timeout_ms = 300 * 1000;

    // Number of fs master connections.
    // Pool size 3 reaches the highest QPS. Pool size 1 supports the most clients, so the default is 1.
    public int master_conn_pool_size = 1;

    // Whether to enable pre-reading, it only controls whether short-circuit read and write, and whether it is turned on.
    public boolean enable_read_ahead = true;
    public String read_ahead_len = "0";
    public String drop_cache_len = "1MB";

    public long failed_worker_ttl_ms = 10 * 60 * 1000;

    public boolean enable_unified_fs  = true;

    public boolean enable_rust_read_ufs  = false;

    /**
     * Serve mounted cache hits without the Rust UFS fallback: no UFS client is created and a
     * worker failure is returned to Java. Set by {@link CurvineFilesystemProvider} for the
     * proxy filesystems, which fall back to the native UFS client themselves.
     */
    public boolean disable_rust_fallback_read_ufs = false;

    public boolean enable_fallback_read_ufs = true;

    public int umask = 022;

    public long mount_update_ttl_ms = 10 * 1000;

    public long sync_check_interval_min_ms = 100;

    public long sync_check_interval_max_ms = 1000;

    public long max_sync_wait_timeout_ms = 5 * 60 * 1000;

    public int sync_check_log_tick = 3;

    // Transfer service routing. Endpoints are comma-separated host:port values.
    // Transfer is always on: an empty endpoint list routes to the master's
    // embedded transfer service, a non-empty one to a standalone transfer.
    public String transfer_endpoints = "";
    public int transfer_client_pending_queue_size = 1024;
    public int transfer_client_submit_concurrency = 64;

    public boolean enable_block_conn_pool = true;
    public int block_conn_idle_size = 128;
    public long block_conn_idle_time_ms = 60 * 1000;

    public String small_file_size = "4MB";

    public boolean enable_smart_prefetch = true;

    public String large_file_size = "10GB";

    public int max_read_parallel = 8;

    public long sequential_read_threshold = 7;

    // Log configuration, default to standard output.
    public String log_level = "info";
    public String log_dir = "stderr";
    public String log_file_name = "";
    public int max_log_files = 3;
    public boolean display_thread = false;
    public boolean display_position = true;

    // curvine configures prefix.
    public static final String PREFIX = "fs.cv";

    public static final String HOSTNAME_KEY = "CURVINE_CLIENT_HOSTNAME";

    public FilesystemConf(Configuration conf) throws IllegalAccessException {
        client_hostname = getClientHostname();

        // Get the configuration set by -D, which overwrites the configuration file.
        Set<String> names = System.getProperties().stringPropertyNames();
        for(String name : names) {
            if (name.startsWith(PREFIX)) {
                conf.set(name, System.getProperty(name));
            }
        }

        for(Field field : getClass().getDeclaredFields())  {
            if (isTransferField(field)) {
                continue;
            }
            String key = String.format("%s.%s", PREFIX, field.getName());
            String value = conf.get(key);

            if (value == null) {
                continue;
            }

            field.setAccessible(true);
            value = value.trim();
            String fieldType = field.getType().getName();
            switch (fieldType) {
                case "java.lang.String":
                    if ("master_addrs".equals(field.getName())) {
                        field.set(this, normalizeCsv(value));
                    } else {
                        field.set(this, value);
                    }
                    break;
                case "int":
                    field.setInt(this, Integer.parseInt(value));
                    break;
                case "long":
                    field.setLong(this, Long.parseLong(value));
                    break;
                case "boolean" :
                    field.setBoolean(this, Boolean.parseBoolean(value));
                    break;
                default:
                    throw new RuntimeException("Unsupported Type: " + fieldType);
            }
        }

        String transferEndpoints = conf.get(PREFIX + ".transfer.endpoints");
        if (transferEndpoints != null) {
            transfer_endpoints = normalizeCsv(transferEndpoints);
        }
        String transferClientPendingQueueSize =
                conf.get(PREFIX + ".transfer.client_pending_queue_size");
        if (transferClientPendingQueueSize != null) {
            transfer_client_pending_queue_size = Integer.parseInt(transferClientPendingQueueSize.trim());
        }
        String transferClientSubmitConcurrency =
                conf.get(PREFIX + ".transfer.client_submit_concurrency");
        if (transferClientSubmitConcurrency != null) {
            transfer_client_submit_concurrency = Integer.parseInt(transferClientSubmitConcurrency.trim());
        }
    }

    public String toToml() throws IllegalAccessException {
        StringBuilder builder = new StringBuilder();
        for(Field field : getClass().getDeclaredFields()) {
            field.setAccessible(true);
            if (Modifier.isStatic(field.getModifiers()) || isTransferField(field)) {
                continue;
            }

            String fieldType = field.getType().getName();
            Object value = field.get(this);
            if (value == null) {
                continue;
            }
            switch (fieldType) {
                case "java.lang.String":
                    value = "\"" + value + "\"";
                    break;
                case "int":
                case "long":
                case "boolean" :
                    break;
                default:
                    throw new RuntimeException("Unsupported Type: " + fieldType);
            }
            builder.append(String.format("%s = %s\n", field.getName(), value));
        }

        builder.append("\n[transfer]\n");
        builder.append("endpoints = [");
        boolean first = true;
        for (String endpoint : transfer_endpoints.split(",")) {
            String trimmed = endpoint.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            if (!first) {
                builder.append(", ");
            }
            builder.append('"').append(escapeTomlString(trimmed)).append('"');
            first = false;
        }
        builder.append("]\n");
        builder.append("client_pending_queue_size = ")
                .append(transfer_client_pending_queue_size)
                .append("\n");
        builder.append("client_submit_concurrency = ")
                .append(transfer_client_submit_concurrency)
                .append("\n");

        return builder.toString();
    }

    private static boolean isTransferField(Field field) {
        return "transfer_endpoints".equals(field.getName())
                || "transfer_client_pending_queue_size".equals(field.getName())
                || "transfer_client_submit_concurrency".equals(field.getName());
    }

    private static String escapeTomlString(String value) {
        return value.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", "\\r")
                .replace("\n", "\\n")
                .replace("\t", "\\t");
    }

    static String normalizeCsv(String value) {
        StringBuilder builder = new StringBuilder();
        for (String part : value.split(",")) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            if (builder.length() > 0) {
                builder.append(',');
            }
            builder.append(trimmed);
        }
        return builder.toString();
    }

    static String trimEnvHostname(String hostname) {
        if (hostname == null) {
            return null;
        }
        String trimmed = hostname.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private String getClientHostname() {
        // In the k8s environment, POD_IP is used by default as client hostname
        String hostname = trimEnvHostname(System.getenv("POD_IP"));
        if (hostname == null) {
            // Use CURVINE_CLIENT_HOSTNAME environment variable.
            hostname = trimEnvHostname(System.getenv(HOSTNAME_KEY));
        }

        if (hostname != null) {
            return hostname;
        } else {
            try {
                // Use native IP.
                return InetAddress.getLocalHost().getHostName();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public String toString() {
        return "FilesystemConf{" +
                "master_addrs='" + master_addrs + '\'' +
                ", client_hostname='" + client_hostname + '\'' +
                ", io_threads=" + io_threads +
                ", worker_threads=" + worker_threads +
                ", replicas=" + replicas +
                ", block_size='" + block_size + '\'' +
                ", short_circuit=" + short_circuit +
                ", write_chunk_size='" + write_chunk_size + '\'' +
                ", write_chunk_num=" + write_chunk_num +
                ", write_batch_chunks=" + write_batch_chunks +
                ", read_chunk_size='" + read_chunk_size + '\'' +
                ", read_chunk_num=" + read_chunk_num +
                ", read_pipeline_depth=" + read_pipeline_depth +
                ", read_parallel=" + read_parallel +
                ", read_slice_size='" + read_slice_size + '\'' +
                ", max_cache_block_handles=" + max_cache_block_handles +
                ", storage_type='" + storage_type + '\'' +
                ", ttl_ms=" + ttl_ms +
                ", ttl_action='" + ttl_action + '\'' +
                ", conn_retry_max_duration_ms=" + conn_retry_max_duration_ms +
                ", conn_retry_min_sleep_ms=" + conn_retry_min_sleep_ms +
                ", conn_retry_max_sleep_ms=" + conn_retry_max_sleep_ms +
                ", rpc_retry_max_duration_ms=" + rpc_retry_max_duration_ms +
                ", rpc_retry_min_sleep_ms=" + rpc_retry_min_sleep_ms +
                ", rpc_retry_max_sleep_ms=" + rpc_retry_max_sleep_ms +
                ", rpc_close_idle=" + rpc_close_idle +
                ", conn_timeout_ms=" + conn_timeout_ms +
                ", rpc_timeout_ms=" + rpc_timeout_ms +
                ", data_timeout_ms=" + data_timeout_ms +
                ", master_conn_pool_size=" + master_conn_pool_size +
                ", enable_read_ahead=" + enable_read_ahead +
                ", read_ahead_len='" + read_ahead_len + '\'' +
                ", drop_cache_len='" + drop_cache_len + '\'' +
                ", failed_worker_ttl_ms=" + failed_worker_ttl_ms +
                ", enable_unified_fs=" + enable_unified_fs +
                ", enable_read_ufs=" + enable_rust_read_ufs +
                ", disable_rust_fallback_read_ufs=" + disable_rust_fallback_read_ufs +
                ", enable_fallback_read_ufs=" + enable_fallback_read_ufs +
                ", umask=" + umask +
                ", mount_update_ttl_ms=" + mount_update_ttl_ms +
                ", sync_check_interval_min_ms=" + sync_check_interval_min_ms +
                ", sync_check_interval_max_ms=" + sync_check_interval_max_ms +
                ", max_sync_wait_timeout_ms=" + max_sync_wait_timeout_ms +
                ", sync_check_log_tick=" + sync_check_log_tick +
                ", transfer_endpoints='" + transfer_endpoints + '\'' +
                ", enable_block_conn_pool=" + enable_block_conn_pool +
                ", block_conn_idle_size=" + block_conn_idle_size +
                ", block_conn_idle_time_ms=" + block_conn_idle_time_ms +
                ", small_file_size='" + small_file_size + '\'' +
                ", enable_smart_prefetch=" + enable_smart_prefetch +
                ", large_file_size='" + large_file_size + '\'' +
                ", max_read_parallel=" + max_read_parallel +
                ", sequential_read_threshold=" + sequential_read_threshold +
                ", log_level='" + log_level + '\'' +
                ", log_dir='" + log_dir + '\'' +
                ", log_file_name='" + log_file_name + '\'' +
                ", max_log_files=" + max_log_files +
                ", display_thread=" + display_thread +
                ", display_position=" + display_position +
                '}';
    }
}
