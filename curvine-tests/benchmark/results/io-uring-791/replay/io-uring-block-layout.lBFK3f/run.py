"""Matched, same-binary Curvine layout experiment. Run from any directory."""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import random
import re
import resource
import signal
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
ARCHIVED = HERE.parent / "io-uring-e2e-research.2z270d"
spec = importlib.util.spec_from_file_location("archive_matrix", ARCHIVED / "matrix.py")
previous = importlib.util.module_from_spec(spec)
spec.loader.exec_module(previous)
bench = previous.bench
SERVER = ARCHIVED / "server-selected"
CLI = previous.BASE / "cv"
FUSE = previous.BASE / "fuse"
FINALIZED = re.compile(r'^block_store_stripe_lock_wait_us_count\{operation="finalize"\} (\d+)$', re.M)
ARMS = [(1, False), (1, True), (4, False), (4, True)]


def config(ports, enabled, block_mib, mode):
    text = previous.cluster_toml(ports, enabled)
    old = 'block_size = "1MB"'
    assert text.count(old) == 1
    text = text.replace(old, f'block_size = "{block_mib}MB"')
    return text + (previous.matrix.MOUNT_SETTINGS if mode == "fuse" else "")


def finalize_count(metrics):
    match = FINALIZED.search(metrics.read_text())
    return int(match[1]) if match else 0


def run_arm(opts, folder, ports, workload, threads, enabled, block_mib):
    bench.cluster_toml = lambda ports, enabled: config(ports, enabled, block_mib, opts.mode)
    row = bench.run_arm(opts, folder, ports, workload, threads, enabled)
    if row["status"] != "verified":
        raise RuntimeError(f'{folder}: {row.get("reason", row["status"])}')
    assert row["worker_active_ring_fds"] == row["worker_ring_fds"] == (2 if enabled else 0)
    before = next(folder / name for name in ("before.prom", "mounted.prom", "startup.prom")
                  if (folder / name).exists())
    writes = next(r["bytes"] for r in row["results"] if r["op"] == "write_big")
    blocks = finalize_count(folder / "after.prom") - finalize_count(before)
    assert blocks * block_mib * bench.MIB == writes, (folder, blocks, writes)
    row["finalized_blocks"] = blocks
    return row


def main():
    parse = argparse.ArgumentParser(description=__doc__)
    parse.add_argument("output")
    parse.add_argument("--groups", type=int, default=5)
    parse.add_argument("--cells", nargs="+", default=["client-throughput-1", "client-throughput-16",
                       "client-mixed_throughput-1", "client-mixed_throughput-16", "fuse-throughput-1",
                       "fuse-throughput-16", "fuse-mixed_throughput-1", "fuse-mixed_throughput-16"])
    args = parse.parse_args()
    dest = HERE / args.output
    dest.mkdir()
    bins = {p.name: hashlib.file_digest(p.open("rb"), "sha256").hexdigest() for p in (SERVER, CLI, FUSE)}
    bench.save_json(dest / "run.json", dict(kernel=os.uname().release, cpus=len(os.sched_getaffinity(0)),
        groups=args.groups, cells=args.cells, binaries=bins, excluded_warmup=0, filesystem_blocks_mib=[1,4],
        app_and_rpc_mib=1, files=64, file_mib=4, mixed_cap_mib=384))
    resource.setrlimit(resource.RLIMIT_CORE, (0, resource.getrlimit(resource.RLIMIT_CORE)[1]))
    signal.signal(signal.SIGTERM, bench.interrupt)
    with (dest / "rows.jsonl").open("w") as out:
        for rep in range(args.groups + 1):
            cells = args.cells.copy()
            random.Random(1791 + (rep + 1) // 2).shuffle(cells)
            if rep % 2 == 0:
                cells.reverse()
            for cell in cells:
                mode, workload, thread_count = cell.split("-")
                threads = int(thread_count)
                opts = SimpleNamespace(server=SERVER, cli=CLI, fuse=FUSE, files=64, file_mib=4, mixed_mib=384,
                    mixed_seconds=30, startup_timeout=40, timeout=90, mode=mode, worker_env={}, expected_rings=2)
                pair = dest / f"{rep:02}-{cell}"
                pair.mkdir()
                ports = bench.allocate_ports()
                # Use a balanced four-period design for the first four measured groups.
                order = (0, 1, 3, 2)
                shift = (rep - 1 + args.cells.index(cell)) % 4
                for index in order:
                    block_mib, enabled = ARMS[(index + shift) % 4]
                    name = f'{"ring" if enabled else "local"}-{block_mib}m'
                    row = run_arm(opts, pair / name, ports, workload, threads, enabled, block_mib)
                    row.update(repetition=rep, cell=cell, mode=mode, pair=pair.name, arm=name, block_mib=block_mib)
                    print(json.dumps(row), file=out, flush=True)
                    print(pair.name, name, row["finalized_blocks"], flush=True)


if __name__ == "__main__":
    main()
