from __future__ import annotations

import argparse
import importlib.util
import json
import os
import random
import re
import resource
import signal
import statistics
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

RUN = Path(__file__).resolve().parent
REPO = RUN.parent.parent
spec = importlib.util.spec_from_file_location("worker_bench", REPO / "curvine-tests/benchmark/worker-io-uring-local.py")
bench = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = bench
spec.loader.exec_module(bench)
MOUNT_SETTINGS = """
[fuse]
io_threads = 8
worker_threads = 8
clone_fd = true
direct_io = true
write_back_cache = false
enable_splice = false
fuse_opts = ["allow_other"]
log = { level = "warn", log_dir = "stderr" }
"""


def count_rings(pid):
    rings = 0
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            rings += os.readlink(fd) == "anon_inode:[io_uring]"
        except FileNotFoundError:
            continue
    return rings


def get_mount_type(mount):
    query = subprocess.run(["findmnt", "--noheadings", "--output", "FSTYPE", "--mountpoint", str(mount)],
                           capture_output=True, text=True, timeout=5, check=False)
    return query.stdout.strip() if query.returncode == 0 else None


@contextmanager
def mounted(args, state, out, conf, master, worker, record):
    mount = state / "mount"
    mount.mkdir()
    log = out / "fuse.log"
    cmd = ["sudo", "-n", "--", "sh", "-c", 'printf "fuse_pid=%s\\n" "$$"; exec "$@"', "fuse-bench",
           str(args.fuse), "--conf", str(conf), "--mnt-path", str(mount), "--web-port", "0"]
    with log.open("wb") as output:
        proc = subprocess.Popen(cmd, cwd=state, env=bench.child_env(state), start_new_session=True,
                                stdout=output, stderr=subprocess.STDOUT)
    pid = None
    try:
        def ready():
            kind = get_mount_type(mount)
            if kind is None:
                return None
            if kind != "fuse" and not kind.startswith("fuse."):
                raise RuntimeError(f"unexpected mount type {kind}")
            stat = subprocess.run(["stat", "-c", "%F", str(mount)], capture_output=True, text=True,
                                  timeout=5, check=True)
            if stat.stdout.strip() != "directory":
                raise RuntimeError("mount root did not report a directory")
            return kind

        record["mount_type"] = bench.wait_ready("Curvine mount", 20, ready, proc, master, worker)
        log_text = bench.read_text(log)
        match = re.search(r"^fuse_pid=(\d+)$", log_text, re.M)
        if not match or bench.CONFIG_WARNING.search(log_text):
            raise RuntimeError("FUSE mount configuration warnings or missing process ID")
        pid = int(match[1])
        yield mount, SimpleNamespace(pid=pid)
    finally:
        if pid is not None and proc.poll() is None:
            subprocess.run(["sudo", "-n", "--", "kill", "-TERM", str(pid)],
                           capture_output=True, timeout=5, check=False)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        if get_mount_type(mount):
            unmount = ["sudo", "-n", "--", "umount", "--", str(mount)]
            result = subprocess.run(unmount, capture_output=True, text=True, timeout=10, check=False)
            if result.returncode and get_mount_type(mount):
                subprocess.run(unmount[:4] + ["--lazy"] + unmount[4:], timeout=10, check=True)
        try:
            proc.wait(timeout=7)
        except subprocess.TimeoutExpired:
            bench.stop(proc)
        if get_mount_type(mount):
            raise RuntimeError(f"mount still active: {mount}")


def validate(report, workload, threads, args):
    mixed = workload == "mixed_throughput"
    rows = report["results"]
    cfg = report["config"]
    if (cfg["mode"] != args.mode or cfg["threads"] != threads or cfg["block_size"] != bench.MIB
            or cfg["working_set_files"] != (args.files if mixed else None)):
        raise RuntimeError(f"unexpected benchmark config: {cfg}")
    if len(rows) != 2 or {r["op"] for r in rows} != {"read_big", "write_big"}:
        raise RuntimeError("missing measured read/write operations")
    for row in rows:
        if (row["group"] != workload or row["errors"] or not row["operations"]
                or row["bytes"] != row["operations"] * args.file_mib * bench.MIB
                or (not mixed and row["operations"] != args.files)):
            raise RuntimeError(f"invalid {workload} row: {row}")
    return rows


def run_benchmark(args, state, out, conf, ports, workload, threads, master, worker, startup, record):
    enabled = record["requested"] == "io_uring"
    record["worker_ring_fds"] = count_rings(worker.pid)
    if record["worker_ring_fds"] != (2 if enabled else 0):
        raise RuntimeError(f"unexpected active worker ring count: {record['worker_ring_fds']}")
    if args.mode == "client":
        return bench.original_benchmark(args, state, out, conf, ports, workload, threads, master, worker, startup, record)

    with mounted(args, state, out, conf, master, worker, record) as (mount, fuse):
        cli = [str(args.cli), "--conf", str(conf), "--master-addrs",
               f"{bench.HOST}:{ports.master_rpc}", "bench"]
        common = ["--mode", "fuse", "--path", f"file://{mount}/__e2e_bench__",
                  "--block-size", bench.BLOCK, "--threads", str(threads),
                  "--files-per-dir", "1000", "--json"]
        file_size = f"{args.file_mib}MB"
        cmd = cli + common + ["--workload", workload, "--big-file-size", file_size, "--big-file-count",
                              str(args.files // threads), "--keep-data"]
        before = bench.scrape(out, ports, "mounted")
        if workload == "mixed_throughput":
            prefill = cli + ["prefill", "--files", str(args.files), "--file-size", file_size] + common
            seed = bench.run_cli(prefill, out, state, "prefill", args.timeout, record)
            if (seed["errors"] or seed["operations"] != args.files
                    or seed["bytes"] != args.files * args.file_mib * bench.MIB):
                raise RuntimeError("incomplete mixed prefill")
            after_seed = bench.scrape(out, ports, "before")
            record["prefill_ring_bytes"] = bench.ring_deltas(before, after_seed)
            before = after_seed
            cmd += ["--working-set-files", str(args.files), "--duration", f"{args.mixed_seconds}s",
                    "--total-size", f"{args.mixed_mib}MB"]
        bench.check_running(master, worker)
        u0, s0, birth = bench.cpu_sample(out, fuse, "fuse-before")
        report = bench.run_cli(cmd, out, state, "bench", args.timeout, record, worker)
        u1, s1, end_birth = bench.cpu_sample(out, fuse, "fuse-after")
        if end_birth != birth or u1 < u0 or s1 < s0:
            raise RuntimeError("FUSE daemon CPU counters changed unexpectedly")
        record["fuse_cpu_s"] = (u1 + s1 - u0 - s0) / os.sysconf("SC_CLK_TCK")
        bench.check_running(master, worker)
        record["results"] = validate(report, workload, threads, args)
        record["ring_bytes"] = bench.ring_deltas(before, bench.scrape(out, ports, "after"))
        if not get_mount_type(mount):
            raise RuntimeError("mount disappeared during benchmark")


def execute(args):
    args.output = RUN / args.label
    args.output.mkdir()
    original_conf = bench.cluster_toml
    bench.original_benchmark = bench.benchmark
    bench.benchmark = run_benchmark
    bench.cluster_toml = lambda ports, enabled: original_conf(ports, enabled) + (
        MOUNT_SETTINGS if args.mode == "fuse" else ""
    )
    bench.save_json(args.output / "run.json", {
        "argv": sys.argv, "settings": vars(args) | {"output": str(args.output),
            "server": str(args.server), "cli": str(args.cli), "fuse": str(args.fuse)},
        "available_cpus": len(os.sched_getaffinity(0)), "kernel": os.uname().release,
        "git": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
    })
    cells = [(w, t) for w in args.workloads.split(",") for t in map(int, args.clients.split(","))]
    if not cells or any(w not in bench.WORKLOADS or t < 1 or args.files % t for w, t in cells):
        raise ValueError("workloads must be from the benchmark and clients must divide the file count")
    with (args.output / "rows.jsonl").open("w") as rows:
        for group in range(args.reps + int(args.warmup)):
            rep = group if args.warmup else group + 1
            # Reverse the arm order between adjacent groups. Rotate cases as well.
            order = cells[:]
            random.Random(791 + (rep + 1) // 2).shuffle(order)
            if rep % 2 == 0:
                order.reverse()
            for workload, threads in order:
                pair = args.output / f"{rep:02}-{workload}-p{threads}"
                pair.mkdir()
                ports = bench.allocate_ports()
                for enabled in (False, True) if rep % 2 == 0 else (True, False):
                    name = "on" if enabled else "off"
                    arm = pair / name
                    row = bench.run_arm(args, arm, ports, workload, threads, enabled)
                    row.update(pair=pair.name, repetition=rep, mode=args.mode, arm=name)
                    print(json.dumps(row), file=rows, flush=True)
                    rates = " ".join(f"{r['op']} {r['value']:.0f}" for r in row.get("results", []))
                    print(f"{pair.name}/{name}: {row['status']} {row.get('reason', rates)}", flush=True)
                    if row["status"] != "verified":
                        raise RuntimeError(f"benchmark arm failed verification: {arm / 'trial.json'}")


def median(rows):
    return statistics.median(rows)


def summary(results):
    rows = [json.loads(line) for line in (results / "rows.jsonl").read_text().splitlines()]
    pairs = {}
    for row in rows:
        if row["repetition"] and row["status"] == "verified":
            key = (row["mode"], row["workload"], row["threads"])
            pairs.setdefault(key, {}).setdefault(row["pair"], {})[row["arm"]] = row
    print("mode workload clients op n MiB/s(off on) paired_change wins p95_ms(off on) p99_ms(off on) CPU_ms/GiB(off on)")
    for key, grouped in sorted(pairs.items()):
        groups = [p for p in grouped.values() if p.keys() == {"on", "off"}]
        if not groups:
            continue
        for op in ("read_big", "write_big"):
            def measurements(arm, metric):
                return [next(r[metric] for r in p[arm]["results"] if r["op"] == op) for p in groups]
            off, on = measurements("off", "value"), measurements("on", "value")
            ratio = [b/a for a, b in zip(off, on)]
            p95 = [median(measurements(arm, "latency_p95_ms")) for arm in ("off", "on")]
            p99 = [median(measurements(arm, "latency_p99_ms")) for arm in ("off", "on")]
            print(*key, op, len(groups), f"{median(off):.1f} {median(on):.1f}",
                  f"{100*(median(ratio)-1):+.1f}% {sum(r > 1 for r in ratio)}/{len(ratio)}",
                  *(f"{p:.1f}" for p in p95+p99), "see cpu row")
        cpu_rows = {}
        for arm in ("off", "on"):
            times = []
            for p in groups:
                cpu = p[arm]["worker_cpu"]
                gib = sum(r["bytes"] for r in p[arm]["results"]) / (1 << 30)
                times.append(1000*(cpu["user_sec"] + cpu["system_sec"])/gib)
            cpu_rows[arm] = times
        ratios = [b/a for a, b in zip(cpu_rows["off"],cpu_rows["on"])]
        print(*key, "worker_cpu", len(groups),
              *(f"{median(cpu_rows[arm]):.0f}" for arm in ("off", "on")),
              f"{(median(ratios)-1)*100:+.1f}%")
        if key[0] == "fuse":
            print(*key, "fuse_cpu", len(groups),
                  *(f"{median(1000*p[arm]['fuse_cpu_s']/ (sum(r['bytes'] for r in p[arm]['results'])/(1<<30)) for p in groups):.0f}"
                    for arm in ("off", "on")))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, bench.interrupt)
    resource.setrlimit(resource.RLIMIT_CORE, (0, resource.getrlimit(resource.RLIMIT_CORE)[1]))
    parser = argparse.ArgumentParser()
    parser.add_argument("label")
    parser.add_argument("--mode", choices=("client", "fuse"), default="client")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--warmup", action="store_true")
    parser.add_argument("--clients", default="1,16")
    parser.add_argument("--workloads", default="throughput,mixed_throughput")
    parser.add_argument("--files", type=int, default=64)
    parser.add_argument("--file-mib", type=int, default=4)
    parser.add_argument("--mixed-mib", type=int, default=384)
    parser.add_argument("--summarize", action="store_true")
    args = parser.parse_args()
    args.fuse = RUN / "fuse"
    args.server = RUN / "server"
    args.cli = RUN / "cv"
    args.mixed_seconds = 30
    args.startup_timeout = 30
    args.timeout = 70
    if args.summarize:
        summary(RUN / args.label)
    else:
        execute(args)
