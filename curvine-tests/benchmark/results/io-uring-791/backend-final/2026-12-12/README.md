# December 12 write-behind and inline-read rerun

This rerun measures the PR head that adds write-behind acknowledgements for
eligible staged appends and a nonblocking page-cache read before the ring. It
is a VM result. The physical NVMe host and the separate mounted random-open
matrix were not available for this pass and remain unverified on this head.

## Method

- One ext4 VM, 32 vCPUs, kernel `7.0.0-48-generic`, CPU set 0-11 for the
  benchmark and every daemon thread.
- The same release `curvine-server`, `curvine-cli` and `curvine-fuse` binaries
  in both arms. The only differing setting was `[worker] enable_io_uring`.
- One master and one worker. 64 files of 4 MiB were seeded before each arm.
- 20-second measured window after a 2-second ramp. The write arm was capped at
  2 GiB. Pairs alternate which arm runs first.
- `[client] short_circuit = false`, `enable_read_ahead = false`,
  `read_pipeline_depth = 4`, `write_chunk_size = 128KB`. Reads used a 4 KiB or
  128 KiB remote chunk as named by the cell.
- `[worker] enable_send_file = false`, `enable_splice = false`,
  `block_checksum = false`, `block_checksum_verify = false`.
- Throughput is MiB/s. Each percentage is the within-pair change for io_uring
  against LocalFile; the table gives the median of the three pairs.

## Results

| Workload | Pairs | LocalFile → io_uring (MiB/s) | Median change | io_uring wins |
| --- | ---: | ---: | ---: | ---: |
| SDK 4 KiB read ×64 | 3 | 391 / 386 / 445 → 941 / 907 / 910 | **+134.8%** | 3/3 |
| SDK 128 KiB read ×64 | 3 | 3,928 / 3,878 / 3,745 → 4,295 / 4,050 / 4,174 | **+9.4%** | 3/3 |
| FUSE 4 KiB streaming read ×64 | 3 | 322 / 274 / 355 → 699 / 563 / 708 | **+105.8%** | 3/3 |
| SDK 128 KiB write ×1 | 3 | 436 / 260 / 488 → 520 / 376 / 481 | **+19.3%** | 2/3 |

The write cell was noisy in the mixed matrix, so it was rerun alone with six
pairs on an otherwise idle machine:

| Workload | Pairs | LocalFile → io_uring (MiB/s) | Median change | io_uring wins |
| --- | ---: | ---: | ---: | ---: |
| SDK 128 KiB write ×1 | 6 | 470 / 497 / 479 / 490 / 452 / 452 → 591 / 561 / 544 / 565 / 545 / 589 | **+18.0%** | 6/6 |

Worker CPU for the 2 GiB write arm rose from 2.8-3.1 to 3.4-3.8 seconds in the
six-pair run. The ring path trades CPU for the removed one-writer stall.

## Routing checks

Every row passed the benchmark's routing invariant. In the disabled arm
`ring_bytes = cached_bytes = 0`. In the enabled arm `ring_bytes +
cached_bytes = worker_bytes`; the write rows had `cached_bytes = 0` and all
2 GiB in `ring_bytes`.

The warm read cells were served by the inline `RWF_NOWAIT` path, so their
`ring_bytes` was zero and `cached_bytes` equalled the worker bytes. The read
gains therefore measure the opt-in backend's inline page-cache path, not ring
completions. The write gains are ring completions.

## Files

`summary.csv` lists the per-pair rates, worker CPU seconds, change percentage,
and the enabled arm's ring and cached bytes in MiB for both runs. Replay with
`curvine-tests/benchmark/worker-io-uring-paired.py` and the settings above.
