# December 13 follow-up screens

These screens follow the December 12 gap analysis. They test four questions:

1. Should a filesystem that rejects `RWF_NOWAIT` (tmpfs) send reads around the
   ring instead of through it?
2. Does a per-device `RWF_NOWAIT` refusal fix cost anything on the read path?
3. Does `IORING_SETUP_DEFER_TASKRUN` help the two worker rings?
4. How much of the December 12 gain remains when LocalFile gets the same
   inline page-cache read and write-behind acknowledgement (the fair baseline)?

They are short VM screens of two interleaved pairs each, not a confirmation
matrix. Two pairs are insufficient to establish a noise threshold or a
repeatable gain. The physical NVMe host was not available.

## Method

- Same VM, kernel, CPU set (0-11) and client and worker settings as the
  [December 12 rerun](../2026-12-12/README.md). `client-4-read-64` is SDK
  4 KiB remote reads by 64 readers over 64 × 4 MiB files, `client-128-read-64`
  uses 128 KiB reads, `fuse-4-read-64` streams 4 KiB FUSE reads, and
  `client-128-write-1` is one 128 KiB SDK writer.
- 10-second windows, 8 prefill threads. Every run passed the harness's
  routing check: no ring or cached bytes in a disabled arm, and `ring_bytes +
  cached_bytes = worker_bytes` in an enabled arm. The one exception is by
  design: the rejected tmpfs bypass in section 1 served its tmpfs reads with
  zero ring and cached bytes, which its driver required.
- Variant screens alternate the unchanged PR head `35f91511` ("incumbent") and
  the variant, each with `enable_io_uring` off and on. Each cell reports the
  median within-pair change of the variant against the incumbent.
- tmpfs screens put the worker data directory on `/dev/shm`. The ext4 data
  disk accepts `RWF_NOWAIT` reads and tmpfs returns `EOPNOTSUPP`.

## 1. Bypassing the ring on tmpfs (rejected)

The first candidate recorded which filesystems reject `RWF_NOWAIT` and sent
their owned reads to the synchronous LocalFile path.

| Data FS | Cell | io_uring | Incumbent (MiB/s) | Candidate (MiB/s) | Median change |
| --- | --- | --- | ---: | ---: | ---: |
| ext4 | SDK 4 KiB read ×64 | on | 942 / 959 | 897 / 945 | −3.1% |
| ext4 | SDK 128 KiB read ×64 | on | 4,514 / 4,485 | 4,462 / 4,464 | −0.8% |
| tmpfs | SDK 4 KiB read ×64 | on | 970 / 900 | 376 / 408 | **−58.0%** |

On tmpfs, ring reads (through io-wq) ran at about 2.4× the synchronous path,
so the bypass was dropped. The prototype is recorded in
`curvine-routing-rejected.diff`, with individual measurements in `summary.csv`.

## 2. Per-device refusal, retained

The retained change keeps every read on the ring and records an `EOPNOTSUPP`
refusal per device (`st_dev`), so tmpfs no longer turns off the inline read for
other filesystems. `ENOSYS`, `EINVAL` and `EPERM` still turn it off for the
whole process; `EPERM` covers a seccomp filter, as suggested in review. The
first version looked up the device on every inline read. The fast version
skips the lookup until some device has refused.

| Version | Data FS | io_uring | Incumbent (MiB/s) | Candidate (MiB/s) | Median change |
| --- | --- | --- | ---: | ---: | ---: |
| lookup on every read | ext4 | on | 958 / 927 | 952 / 913 | −1.1% |
| lookup on every read | tmpfs | on | 955 / 928 | 897 / 907 | −4.1% |
| lookup after a refusal | ext4 | on | 899 / 911 | 935 / 925 | +2.8% |
| lookup after a refusal | tmpfs | on | 923 / 958 | 925 / 899 | −3.0% |

The PR keeps the fast version. Both changes are small in this short screen and
require further sampling.

A single-filesystem worker can't benefit from this fix: a tmpfs-only worker
already used ring reads, and an ext4-only worker never saw a refusal. It
matters for a worker with both kinds of data directory, which the paired
harness doesn't model. The screens measure single-filesystem overhead and do
not quantify gains on mixed filesystems.

## 3. `DEFER_TASKRUN` (not adopted)

The variant replaced `COOP_TASKRUN` with `DEFER_TASKRUN` on both worker rings
(`defer-taskrun.diff`). The kernel accepted it with `SINGLE_ISSUER`.

| Cell | Incumbent (MiB/s) | `DEFER_TASKRUN` (MiB/s) | Median change |
| --- | ---: | ---: | ---: |
| SDK 4 KiB read ×64 | 945 / 921 | 909 / 925 | −1.7% |
| SDK 128 KiB read ×64 | 4,494 / 4,425 | 4,401 / 4,249 | −3.0% |

No gain, so the PR keeps `COOP_TASKRUN`.

## 4. Fair LocalFile baseline

`fair-local-control.diff` is a benchmark-only control behind
`CURVINE_BENCH_FAIR_LOCAL`. With it set and io_uring off, LocalFile gets:

- the same inline `preadv2(RWF_NOWAIT)` attempt for owned reads, falling back
  to `spawn_blocking` + `pread`;
- the same staged-write path and write-behind acknowledgement, with
  `pwrite` on a `spawn_blocking` thread in place of the ring.

Both arms ran the same binary. Readbacks matched between SDK and FUSE in both
directions.

| Cell | Fair LocalFile (MiB/s) | io_uring (MiB/s) | Median change |
| --- | ---: | ---: | ---: |
| SDK 4 KiB read ×64 | 992 / 969 | 923 / 913 | **−6.4%** |
| SDK 128 KiB read ×64 | 4,687 / 4,271 | 4,547 / 4,738 | +4.0% |
| FUSE 4 KiB read ×64 | 686 / 733 | 705 / 706 | −0.5% |
| SDK 128 KiB write ×1 | 488 / 468 | 354 / 544 | −5.6% |

With LocalFile using sendfile and client read-ahead, and no control, the same
cells measured 451 / 447 (SDK 4 KiB),
4,556 / 4,975 (SDK 128 KiB) and 318 / 337 / 338 (FUSE 4 KiB) MiB/s.
A local test briefly overlapped the second FUSE run; its result is retained,
and the final value is a separate repeat.

### Reading

- The December 12 warm-read cells (+135% SDK 4 KiB, +106% FUSE 4 KiB) were
  served by the inline page-cache read, with zero ring bytes. When LocalFile
  has the same path, io_uring is level or slightly behind in this screen.
- The +18% single-writer result used write-behind acknowledgement. With
  the same acknowledgement on a thread pool, the two write pairs disagree
  (−27% and +16%), so this screen can't tell the backends apart.
- None of the screened cells shows the 10–30% backend gain the PR targets.
  Cases the ring could still win (many cold reads in flight on NVMe, per-worker
  rings) weren't in these screens.

## Files

- `summary.csv`: per-pair rates for every screen above.
- `curvine-routing-rejected.diff`, `defer-taskrun.diff`,
  `fair-local-control.diff`: the variants, each against `35f91511`. They are
  benchmark prototypes and aren't part of the PR.

Replay with `curvine-tests/benchmark/worker-io-uring-paired.py`, for example
`--pairs 1 --seconds 10 --prefill-threads 8 --cells client-4-read-64`.
