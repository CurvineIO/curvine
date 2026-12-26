# Worker backend benchmarks

The [November 30 rerun](2026-11-30/README.md) covers the merged worker at `baad9d1e` on the VM and physical NVMe, plus native cross-host SDK reads. The two earlier VM datasets below use `56f0ad72`. The [December 12 rerun](2026-12-12/README.md) covers write-behind acknowledgements and the inline page-cache read on the VM; all four paired cells improved, including the single writer.

These measurements compare LocalFile with io_uring in the same release worker at `56f0ad72`. Both arms used the same SDK, FUSE binary, chunk size, concurrency and CPU affinity. The historical section of the [manifest](manifest.json) identifies these earlier binaries by source commit and SHA-256. The historical three-arm trials also included an earlier worker at `d06f3aae` to measure the effect of the subsequent backend changes.

| E2E workload | First six pairs | November 26, six new pairs | November 26 median interval |
| --- | ---: | ---: | ---: |
| SDK sequential read, 4 KiB, 64 readers | +117.8% | +88.1% | +65.0% to +116.7% |
| SDK sequential read, 128 KiB, 64 readers | +5.0% | +1.8% | −5.4% to +6.8% |
| FUSE sequential read, 4 KiB, 64 readers | +25.4% | +29.5% | +23.4% to +37.2% |
| SDK sequential write, 128 KiB, one writer | −18.2% | −18.5% | −40.2% to +12.2% |
| FUSE 4 KiB random-offset open/read, guest cold advice | +4.3% | +0.1% | −12.9% to +21.6% |
| FUSE 4 KiB random-offset open/read, warm | +0.8% | −0.6% | −8.5% to +1.3% |

Each throughput change is the median of six within-pair percentage changes. For six independent pairs from a continuous distribution, the sample minimum and maximum give a distribution-free 96.875% interval for the population median. Serial correlation on a shared VM can reduce that coverage. The [summary CSV](summary.csv) includes both arm medians, wins, intervals, p95/p99 in milliseconds, worker CPU seconds per application GiB, and worker data requests per application GiB. Streaming latency measures a 4 MiB file operation. The mounted random-read latency includes opening the file, reading and closing it.

The clients and worker used the same ext4 VM. Streaming reads used a warm 256 MiB working set. Each mounted random trial checked the contents of 256 distinct 4 KiB pages and recorded worker process storage-read bytes. The cold-advice trial requested eviction from the guest page cache. Hypervisor caching and same-host networking limit what these measurements establish about physical storage and cross-host performance. The earlier [physical NVMe report](../../../worker-io-uring-nvme.md) identifies its own binaries and controls.

## Recompute the tables

From this directory, run the following commands with Python 3. The first calculation checks ring routing, application bytes and trial completeness. The second checks 132 worker-level samples, including the staged-pwrite and copied-ring write controls.

```sh
python3 summarize.py first rerun > /tmp/curvine-backend-summary.csv
diff -u summary.csv /tmp/curvine-backend-summary.csv
python3 worker_summary.py rerun /tmp
diff -u worker-controls.csv /tmp/worker-controls.csv
```

[First run](first/) and [November 26 run](rerun/) include the stream samples, randomized mounted reads and SDK/FUSE hash checks. For the same-binary comparison, `summarize.py` pairs the enabled and disabled arms and excludes the earlier server. The raw worker samples and the [worker control table](worker-controls.csv) are from November 26.

## Repeat the workloads

Build the release server, CLI and FUSE executable at the measured revision with its lockfile. Put them in `$run/final-bin/`, put the earlier server in `$run/reference/`, and create `$run/src` as a symlink to the checkout containing the [paired harness](../../../worker-io-uring-paired.py). Use a fresh run directory on the storage under test. The mounted runs require a working FUSE mount helper. The original run used CPUs 0–11 for both arms.

```sh
taskset -c 0-11 python3 triads.py "$run" "$run/reference"
taskset -c 0-11 python3 mounted-open.py "$run/final-bin" "$run/mounted"
taskset -c 0-11 python3 hash.py "$run"
```

The first driver rotates all six orders of LocalFile, the previous io_uring worker, and the measured io_uring worker. Streaming reads run for 20 seconds after warm-up. Writes also have a 2 GiB cap. The raw rows give each actual elapsed interval. For just the two current arms, use `worker-io-uring-paired.py` with `--pairs 6 --seconds 20`.
