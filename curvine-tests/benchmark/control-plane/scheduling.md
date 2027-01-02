# Master gRPC connection scheduling

These measurements compare upstream ORPC (`87d6c340`), the prior gRPC implementation (`6b5be167`) and optimized gRPC (`07f70d47`) on the same Linux VM. All 272,160 timed operations completed successfully. Each cell gives the median of three fresh-cluster trials in the order **ORPC / prior gRPC / optimized gRPC**. [Raw samples](scheduling.jsonl)

| Workload | Operations/s | p99 ms | Master CPU µs/op | Client CPU µs/op |
| --- | --- | --- | --- | --- |
| Metadata status | 50,673 / 12,970 / 14,957 | 0.58 / 2.13 / 1.76 | 34 / 127 / 54 | 29 / 171 / 73 |
| Block allocation | 44,124 / 16,540 / 19,703 | 0.69 / 1.67 / 1.22 | 54 / 171 / 78 | 39 / 156 / 68 |
| Client lease | 56,997 / 18,748 / 25,908 | 0.47 / 1.42 / 0.99 | 29 / 127 / 49 | 29 / 151 / 54 |
| Write setup | 7,290 / 5,581 / 6,753 | 2.45 / 4.07 / 4.10 | 181 / 366 / 210 | 161 / 396 / 229 |
| Worker heartbeat | 54,103 / 14,988 / 22,330 | 0.51 / 1.76 / 1.58 | 34 / 127 / 54 | 29 / 166 / 63 |
| Metadata status · 10k | 55,412 / 15,806 / 22,981 | 132.22 / 507.82 / 366.28 | 24 / 122 / 45 | 25 / 161 / 67 |
| Client lease · 10k | 55,222 / 15,978 / 21,614 | 128.65 / 559.82 / 390.08 | 25 / 113 / 43 | 25 / 164 / 70 |

Median throughput rose by 15–49% over the prior gRPC build across all seven workloads. ORPC remained faster on every workload. Metadata CPU fell to 54 µs/op on the master and 73 µs/op on the client, meeting both [#2733](https://github.com/CurvineIO/curvine/issues/2733) targets. The 10,000-request metadata burst reached 22,981 ops/s. Its p99 fell from 508 to 366 ms, still above the 300 ms target. Peak sampled client RSS for that burst fell from 126 to 81 MiB. Write setup was the one workload with a slightly higher p99, from 4.07 to 4.10 ms.

## Measurement method

The optimized binaries were built from the staged source of `07f70d47` before commit. The server version string still reports the parent commit. Each trial used the same release profile, the same benchmark client source and a new single-master cluster with one worker. The default master connection pool size was one. We used four I/O and four worker threads per process, isolated network namespaces and CPUs 20–31. TLS and journaling were disabled for timing. The first five rows used 2,048 operations at concurrency 16. The last two issued 10,000 operations at once. For each trial, CPU per operation is the process CPU delta divided by the completed count. The 100 Hz sampling clock gives a resolution of about 4.9 µs/op at 2,048 operations. This shared VM showed run-to-run variation.

Use the [original build and run instructions](README.md) with the three revisions above. Copy the benchmark example from `6b5be167` into the upstream checkout. The two gRPC revisions already contain the identical example. All three use the same RocksDB archive built from the locked version with identical features. Run each command with `--count 2048 --concurrency 16 --repeat 1 --stress 10000` and a fresh output directory. We rotated the order across trials. The first round ran ORPC, prior gRPC and optimized gRPC. Each subsequent round moved the last build to the front.

## Transport choices

The master and client keep HTTP/2 connection tasks on dedicated I/O threads. Synchronous handlers retain the existing blocking pools. Each connection owns one master handler with its actual peer address. Smaller initial protobuf buffers can grow to the existing message limits. A per-channel semaphore bounds the number of active typed client calls at 512. Waiting calls keep their original deadline and allocate the full gRPC future only after admission.

We kept the fixed HTTP/2 windows. An exploratory client with adaptive flow control returned `ENHANCE_YOUR_CALM` (`too_many_data_frames`) and failed 632 of 10,000 metadata requests. Those results are excluded from the production comparison.
