# November 30 same-binary benchmarks

The release server, CLI and FUSE daemon were built from `baad9d1e`, which integrates the upstream batch-quarantine changes. All subsequent commits in this comparison contain tests, benchmark data or documentation. SHA-256 checks verified that both hosts used identical executables. The baseline and candidate differ only in `worker.enable_io_uring`. [Build and machine manifest](manifest.json)

## End-to-end throughput

Each cell gives the median paired throughput change for io_uring against LocalFile and its 96.9% interval. Throughput is in MiB/s for streaming and IOPS for random opens. Each cell has six interleaved pairs. A positive sign means higher throughput. [Rates, wins, p95/p99, CPU and request counts](summary.csv)

| Workload | Same-host VM | Same-host NVMe |
| --- | ---: | ---: |
| SDK read, 4 KiB, 64 readers | +111.4% (+87.5% to +117.1%) | +23.4% (-0.8% to +29.2%) |
| SDK read, 128 KiB, 64 readers | +0.4% (-4.5% to +11.0%) | -18.8% (-31.8% to +47.2%) |
| FUSE streaming read, 4 KiB, 64 readers | +6.5% (-17.2% to +52.8%) | +12.1% (-16.7% to +27.8%) |
| SDK write, 128 KiB, one writer | -20.0% (-33.4% to +35.3%) | -28.6% (-69.5% to +45.0%) |
| FUSE random open/read, 4 KiB, cold advice | +2.8% (-39.5% to +21.7%) | -43.8% (-62.9% to -7.3%) |
| FUSE random open/read, 4 KiB, warm | -8.8% (-24.3% to +111.2%) | -9.7% (-24.8% to +53.8%) |

At 4 KiB, SDK read traffic used 262,144 worker requests per GiB in both arms. Worker CPU fell from 11.36 to 5.03 seconds per GiB on the VM and from 4.93 to 3.21 on NVMe. Single-writer CPU rose from 1.76 to 2.19 seconds per GiB on the VM and from 1.57 to 2.01 on NVMe.

Both streaming arms used 64 warmed 4 MiB files and a two-second warm-up. Reads ran for 20 seconds. Writes also had a 2 GiB cap. The simple file-operation latency includes the whole 4 MiB operation. On the VM, three pairs completed before a prefill was refused for a disk-capacity reservation. The run resumed after freeing temporary build artifacts, using identical binaries and the same order. The failed prefill contributed zero timed samples. Other compilation was observed on the shared VM during part of the run. The [VM samples](vm/) and [NVMe samples](nvme/) record completed application bytes, worker bytes, ring bytes, request counts, CPU time and each actual measurement window.

## Storage and network conditions

For the random-open workload, each arm read and checked a 4 KiB page in each of 256 distinct files. The cold trial synced its own files and requested eviction with `POSIX_FADV_DONTNEED`. The warm trial loaded the same files into the worker page cache. A random trial verifies 1 MiB of application payload, so the worker CPU-per-GiB estimate has the granularity of a short process CPU sample. The following medians are worker process storage-read bytes per 1 MiB of verified application data. They show the storage traffic attributed by Linux during the operation.

| Host and cache state | LocalFile storage MiB | io_uring storage MiB |
| --- | ---: | ---: |
| VM, guest-cold-advised | 1.38 | 1.33 |
| VM, warm | 0.00 | 0.00 |
| NVMe, guest-cold-advised | 1.21 | 1.19 |
| NVMe, warm | 0.00 | 0.00 |

The NVMe trials used ext4 on a physical NVMe drive. The cold-advice result includes file open, RPC and FUSE overhead. The VM adds a host-side cache that the guest cannot evict. Establishing device saturation would require device-level utilization measurements.

The cross-host SDK ran on the NVMe host while the worker and master ran on the VM. The client connected to the worker over native Curvine TCP on a private overlay network. SSH started the CLI process. Each host used CPUs 0–11. Eight clients seeded the same 256 MiB dataset to bound initial reservations. All measured cross-host reads used 64 clients and the same data checks as the warm streaming rows above. The original 90-second watchdog expired during an untimed LocalFile prefill in the fifth 128 KiB pair. Both arms of that pair were rerun with a 300-second orchestration allowance. The CLI measurement window stayed at 20 seconds. The [unmatched observation](cross-host/unpaired.jsonl) and [interruption record](cross-host/interruption.json) are preserved separately from the six complete pairs. [Cross-host samples](cross-host/) · [Rates and latency](cross-host.csv)

| Cross-host workload | LocalFile MiB/s | io_uring MiB/s | Paired change and interval | Wins |
| --- | ---: | ---: | ---: | ---: |
| SDK read, 4 KiB, 64 readers | 10.8 | 11.9 | +4.3% (-53.0% to +53.7%) | 3/6 |
| SDK read, 128 KiB, 64 readers | 13.5 | 14.0 | +2.4% (-25.2% to +7.4%) | 4/6 |

## Worker controls and integrity

Each host ran 132 worker-level samples with the same release test executable built at `4935a4de`. Its embedded version and SHA-256 were verified, and the worker source matches `baad9d1e`. The read controls compare asynchronous ring dispatch, blocking ring dispatch and LocalFile. The write controls compare staged pwrite, copied ring payloads, shared ring payloads and LocalFile. The tables report throughput, worker CPU per GiB and p95/p99 running-read or completion RPC latency. [VM controls](vm/worker-controls.csv) · [NVMe controls](nvme/worker-controls.csv)

Completed streaming application bytes matched the worker byte counters in every trial. The random-open test checked every requested page against its input and accounted separately for additional worker reads. All counted worker payload bytes in the enabled arm used the ring. The disabled arm reported zero ring bytes. SDK-to-FUSE and FUSE-to-SDK SHA-256 readbacks matched on both backends on both machines. The cross-host driver applied the same worker byte and routing checks to each timed file trial. [VM checksums](vm/hashes.json) · [NVMe checksums](nvme/hashes.json)

## Reproduce

Run these commands in this directory with Python 3.12 or newer. The same-binary [method and replay instructions](../README.md) describe the confidence calculation and the first two runs.

```sh
python3 ../summarize.py vm nvme > /tmp/curvine-same-host.csv
diff -u summary.csv /tmp/curvine-same-host.csv
python3 ../summarize.py cross-host --cases client-4-read-64 client-128-read-64 > /tmp/curvine-cross-host.csv
diff -u cross-host.csv /tmp/curvine-cross-host.csv
for host in vm nvme; do
    python3 ../worker_summary.py "$host" /tmp
    diff -u "$host/worker-controls.csv" /tmp/worker-controls.csv
done
```

For a new same-host run, place the three release executables under `$run/final-bin` and link `$run/src` to this checkout. Run each host’s commands serially. The original trials pinned both arms to CPUs 0–11. On the NVMe host, the mount helper started and stopped the same FUSE binary through a private pipe. The workload, CPU affinity and routing checks were identical across arms.

```sh
taskset -c 0-11 python3 ../hash.py "$run"
taskset -c 0-11 python3 ../../../../worker-io-uring-paired.py "$run/final-bin" "$run/stream" --pairs 6 --seconds 20
taskset -c 0-11 python3 ../mounted-open.py "$run/final-bin" "$run/mounted"
```

For the cross-host case, the two machines need reachable private addresses, identical CLI binaries and SSH access to the client host. Supply the private addresses and remote CLI path. The recorded run reused an authenticated OpenSSH control socket. The [driver](../cross-host.py) uses a fresh master and worker for every arm.

```sh
taskset -c 0-11 python3 ../cross-host.py "$run/final-bin" "$run/cross" \
    --worker-address "$worker_addr" --client-address "$client_addr" \
    --ssh-host "$ssh_host" --ssh-control "$ssh_socket" --remote-cli "$remote_cli" \
    --cells client-4-read-64 client-128-read-64
```

For worker-level controls, point the scratch directory at the measured ext4 filesystem. Each command prints its JSON sample rows with a `WORKER_READ_BENCH` or `WORKER_WRITE_BENCH` prefix.

```sh
export CURVINE_WRITE_BENCH_DIR="$run" CURVINE_READ_BENCH_BLOCKS=128 CURVINE_READ_BENCH_REPS=6
export CURVINE_WRITE_BENCH_BLOCKS=128 CURVINE_WRITE_BENCH_REPS=6 CURVINE_WRITE_BENCH_VERIFY=1
read_test=worker::worker_server::write_benchmark::read_benchmark::worker_read_ablation
write_test=worker::worker_server::write_benchmark::worker_write_ablation
taskset -c 0-11 cargo test --release --locked -p curvine-worker --lib "$read_test" -- --ignored --exact --nocapture
taskset -c 0-11 cargo test --release --locked -p curvine-worker --lib "$write_test" -- --ignored --exact --nocapture
export CURVINE_WRITE_BENCH_COMPARE_COPY=1
taskset -c 0-11 cargo test --release --locked -p curvine-worker --lib "$write_test" -- --ignored --exact --nocapture
```
