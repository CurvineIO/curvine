# Control-plane transport comparison

The [master gRPC scheduling report](scheduling.md) compares upstream ORPC with gRPC before and after the transport optimizations. It includes [all nine trials](scheduling.jsonl).

## Original migration results

One master, one worker and one native client ran the same five workloads on ORPC baseline `691d0d76` and gRPC candidate `0c9e6221`. Each cell is the median of three fresh-cluster trials. The first five rows offered 16 concurrent operations and completed 2,048 per trial. The final two offered 10,000 concurrent operations in a single burst. All 181,440 timed operations succeeded. The raw samples include durations, failures and separate received and transmitted byte counts. [Raw measurements](results.jsonl)

| Workload | ORPC ops/s | ORPC p50 ms | ORPC p99 ms | ORPC bytes/op | gRPC ops/s | gRPC p50 ms | gRPC p99 ms | gRPC bytes/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Metadata status | 25,558 | 0.38 | 7.50 | 208 | 10,902 | 1.11 | 3.95 | 306 |
| Block allocation | 24,241 | 0.58 | 1.47 | 316 | 8,975 | 1.30 | 3.78 | 416 |
| Client lease | 42,353 | 0.31 | 1.79 | 218 | 11,380 | 1.14 | 3.34 | 322 |
| Streaming write setup | 5,458 | 1.84 | 6.60 | 1,284 | 3,817 | 3.14 | 7.40 | 1,510 |
| Worker heartbeat | 31,005 | 0.40 | 1.35 | 229 | 9,849 | 1.28 | 4.34 | 333 |
| Metadata status (10k) | 41,208 | 106.83 | 179.43 | 201 | 13,077 | 339.71 | 591.73 | 266 |
| Client lease (10k) | 46,062 | 95.96 | 164.26 | 210 | 14,426 | 349.36 | 558.01 | 256 |

At concurrency 16, gRPC median throughput was lower on each workload. The metadata status p99 fell from 7.50 to 3.95 ms, while the other four p99 values rose. In the 10k metadata burst, gRPC delivered about 32% of baseline throughput and p99 rose from 179 to 592 ms. The 10k rows include client, connection-pool and server queueing. The concurrency figure counts outstanding application operations. The harness measures established sockets and cannot determine how many HTTP/2 streams were active at an instant. Bytes/op includes both directions on the client-side Ethernet interface with offloads disabled. It includes requests, responses, TCP ACKs, HTTP/2 metadata and any concurrent background traffic crossing that interface. Master-to-worker traffic within the server namespace stays outside this counter.

## Process resources

The entries in each cell are master / worker / client. CPU is user plus system microseconds per completed operation, sampled from process jiffies at 100 Hz. A rounded zero can represent less than one tick. RSS is peak sampled resident MiB and TCP is peak sampled established sockets owned by each process, including connections to peers on the same host. Sampling starts before the first operation, repeats with a 20 ms wait plus collection time, and finishes after the last one. The table shows the median of the three trial values. Short-lived peaks can be missed.

| Workload | ORPC CPU µs/op | ORPC RSS MiB | ORPC TCP | gRPC CPU µs/op | gRPC RSS MiB | gRPC TCP |
| --- | --- | --- | --- | --- | --- | --- |
| Metadata status | 34 / 0 / 34 | 64 / 32 / 9 | 5 / 2 / 1 | 146 / 0 / 166 | 73 / 38 / 12 | 5 / 2 / 1 |
| Block allocation | 54 / 0 / 49 | 67 / 32 / 9 | 5 / 2 / 1 | 186 / 0 / 205 | 76 / 38 / 12 | 5 / 2 / 1 |
| Client lease | 29 / 0 / 29 | 67 / 32 / 9 | 5 / 2 / 1 | 151 / 0 / 171 | 76 / 38 / 12 | 5 / 2 / 1 |
| Streaming write setup | 195 / 259 / 166 | 69 / 32 / 9 | 5 / 18 / 17 | 376 / 278 / 420 | 78 / 38 / 12 | 5 / 18 / 17 |
| Worker heartbeat | 39 / 0 / 34 | 69 / 32 / 9 | 5 / 2 / 1 | 146 / 0 / 151 | 79 / 38 / 12 | 5 / 2 / 1 |
| Metadata status (10k) | 25 / 0 / 25 | 70 / 32 / 82 | 5 / 2 / 1 | 124 / 0 / 159 | 83 / 38 / 134 | 5 / 2 / 1 |
| Client lease (10k) | 26 / 0 / 24 | 70 / 32 / 82 | 5 / 2 / 1 | 99 / 0 / 143 | 85 / 38 / 177 | 5 / 2 / 1 |

## Serialization and framing

Each entry uses the same protobuf request and 1,000,000 encodes per trial, with three trials on one pinned core. The ORPC path uses its production message builder and encoder. The gRPC microbenchmark encodes the protobuf and its uncompressed five-byte message prefix. Both reuse the destination buffer. This isolates request encoding and record formation. The network table also captures runtime scheduling, HTTP/2 and response handling. The create request is the first RPC of streaming write setup.

| Request | Protobuf bytes | ORPC record bytes | ORPC ns/encode | gRPC record bytes | gRPC ns/encode |
| --- | ---: | ---: | ---: | ---: | ---: |
| status | 3 | 25 | 67 | 8 | 18 |
| allocate | 80 | 102 | 176 | 85 | 126 |
| lease | 67 | 89 | 152 | 72 | 101 |
| heartbeat | 72 | 94 | 291 | 77 | 222 |
| create | 62 | 84 | 338 | 67 | 287 |

## Workloads and variability

- Metadata status reads the root inode through the native filesystem client. Allocation requests a real worker location for a file created before timing.
- Client lease sends the regular client heartbeat and verifies a positive session timeout. Worker heartbeat registers a separate zero-capacity worker before timing and sends a steady-state heartbeat through the native client to the real master. The second heartbeat source runs in the client process and contributes to its CPU.
- Streaming write setup creates a file, allocates a block and completes the native remote block-writer open. It cancels each writer without sending payload bytes. Per-request latency stops at open. Overall throughput, CPU and wire bytes include cancellation.
- Each workload uses a fresh native client, warms its control connection and waits for the counter barrier. Each trial starts new server processes and storage. The five workload stages reuse that trial's cluster in the order shown above. Reported p50 and p99 are nearest-rank percentiles for successful operations within a trial. Medians are taken independently per column.
- Both transports use a 1 MiB file block. An initial 64 MiB calibration exhausted the disposable worker's allocation capacity. Those failed runs were excluded and both transports were rerun. Journaling and TLS are disabled in the performance trials. Separate functional tests below enable each. The shared VM and virtual link measure this configuration only.

| Workload | ORPC ops/s min–max | gRPC ops/s min–max |
| --- | ---: | ---: |
| Metadata status | 7,956–28,413 | 10,549–12,429 |
| Block allocation | 10,922–29,063 | 7,827–9,984 |
| Client lease | 16,868–52,326 | 9,954–11,666 |
| Streaming write setup | 2,859–7,734 | 3,708–3,942 |
| Worker heartbeat | 15,893–52,897 | 9,136–10,832 |
| Metadata status (10k) | 32,621–47,852 | 10,648–13,999 |
| Client lease (10k) | 30,431–49,108 | 13,889–17,534 |

## Reproduce

The host exposed 32 AMD EPYC-Rome vCPUs and 62.8 GiB of RAM with Linux 7.0.0-44-generic. The workload, master and worker shared CPUs 20 through 31. Each used four I/O and four worker threads. The client used the default single master connection per endpoint. The harness created two Linux network namespaces connected by a veth pair, and disabled TSO, GSO and GRO. Builds used the repository's pinned Rust 1.98.1 toolchain, Cargo release profiles, locked dependencies, and protoc 3.21.12. Run the following in the repository on a Linux host with Curvine's Rust build prerequisites, Python 3, iproute2, ethtool, util-linux and sudo network-namespace privileges. Adapt the CPU list to the machine.

```bash
git fetch https://github.com/CurvineIO/curvine.git refs/pull/2731/head
artifacts=$(mktemp -d)
git worktree add --detach "$artifacts/harness" FETCH_HEAD
git worktree add --detach "$artifacts/old" 691d0d76b61dbce1e6548bb01e9afb20c07894d5
git worktree add --detach "$artifacts/new" 0c9e62218727a7558c4e0b4338faf60f6b40dc45
examples=crates/client/curvine-client-core/examples
suite="$artifacts/harness/curvine-tests/benchmark/control-plane"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_BUILD_JOBS=12
for rev in old new; do
    mkdir -p "$artifacts/$rev/$examples"
    cp "$artifacts/harness/$examples/control_plane_bench.rs" "$artifacts/$rev/$examples/"
    (cd "$artifacts/$rev" && CARGO_TARGET_DIR="$artifacts/$rev-target" cargo build --release --locked -p curvine-server --bin curvine-server)
    (cd "$artifacts/$rev" && CARGO_TARGET_DIR="$artifacts/$rev-target" cargo build --release --locked -p curvine-client-core --example control_plane_bench)
done
cp "$artifacts/harness/$examples/control_plane_codec.rs" "$artifacts/new/$examples/"
(cd "$artifacts/new" && CARGO_TARGET_DIR="$artifacts/new-target" cargo build --release --locked -p curvine-client-core --example control_plane_codec)
for trial in old-1 new-1 new-2 old-2 old-3 new-3; do
    rev=${trial%-*}
    bin="$artifacts/$rev-target/release"
    sudo taskset -c 20-31 python3 "$suite/run.py" --master "$bin/curvine-server" --worker "$bin/curvine-server" \
        --client "$bin/examples/control_plane_bench" --count 2048 --repeat 1 --concurrency 16 --stress 10000 --output "$artifacts/$trial"
done
for n in 1 2 3; do
    taskset -c 20 "$artifacts/new-target/release/examples/control_plane_codec" > "$artifacts/codec-$n.jsonl"
done
```

## Mixed clients, rollout and rollback

The compatibility harnesses use the same two native builds and temporary storage. The baseline client has its original transport. Each probe checks the returned file contents. The operator guide lists settings, listener ports, fallback and rollout order. [Transport and deployment guide](../../../docs/grpc-transport.md)

| Scenario | Verified result |
| --- | --- |
| Old master and worker, new client in explicit ORPC mode | New client read data written by an old client. |
| Old master, upgraded worker and client using ORPC | Worker registered. Status, allocation, lease, heartbeat and remote writer setup succeeded. |
| Dual master and worker, concurrent old and gRPC clients | Writes made by either version were readable by the other. Both completed overlapping remote writer opens. |
| Three journaled masters and one worker, rolling upgrade and downgrade | All 14 stages passed. One master restarted at a time against the same membership and storage. Traffic switched to gRPC and back. The old binaries read files created over gRPC after downgrade. |
| mTLS cluster with legacy and native clients | Old ORPC through authenticated stunnel and native gRPC mTLS exchanged file contents. The explicit fallback used a mapped tunnel. Worker control succeeded through the tunnel and was rejected on the public data port. An anonymous tunnel client was rejected. Both legacy backends bound only to IPv4 loopback. |
| Protobuf and legacy binary payloads | All 216 existing message descriptors matched after accounting for four additive fields. Unit tests verify unchanged nested bincode bytes for worker tasks and Raft redirect addresses. A separate peer-removal test covers native connection-pool cleanup when logical peers share a tunnel. |

The rollout test uses graceful, one-at-a-time restarts. Abrupt leader loss has a separately recorded durability limitation that also reproduced on the baseline. [Prior crash-recovery results](https://github.com/CurvineIO/curvine/pull/2644#issuecomment-7286147605)

Use the worktrees and release binaries from the commands above. The secure test requires stunnel 5 with OpenSSL and generates a disposable CA and identities. The schema check requires the Python protobuf package and protoc.

```bash
old="$artifacts/old-target/release"
new="$artifacts/new-target/release"
oldcli="$old/examples/control_plane_bench"
newcli="$new/examples/control_plane_bench"
sudo python3 "$suite/run.py" --dual --master "$new/curvine-server" --worker "$new/curvine-server" --old-client "$oldcli" --client "$newcli" --count 6 --concurrency 2 --repeat 1 --stress 0 --output "$artifacts/mixed"
sudo python3 "$suite/run.py" --dual --legacy-worker --legacy-client --master "$old/curvine-server" --worker "$new/curvine-server" --client "$newcli" --count 6 --concurrency 2 --repeat 1 --stress 0 --output "$artifacts/new-worker"
sudo python3 "$suite/rolling.py" --old-server "$old/curvine-server" --new-server "$new/curvine-server" --old-client "$oldcli" --new-client "$newcli" --output "$artifacts/rolling"
sudo python3 "$suite/tunnel.py" --server "$new/curvine-server" --old-client "$oldcli" --new-client "$newcli" --stunnel "$(command -v stunnel4)" --output "$artifacts/secure"
python3 "$suite/check_schema.py" "$artifacts/old" "$artifacts/new"
```
