from __future__ import annotations
import argparse
import importlib.util
import inspect
import json
import os
import random
import re
import resource
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

RUN = Path(__file__).resolve().parent
BASE = RUN.parent / "io-uring-e2e-final.zelrUu"
spec = importlib.util.spec_from_file_location("previous_matrix", BASE / "compare.py")
matrix = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = matrix
spec.loader.exec_module(matrix)
bench = matrix.bench
bench.original_benchmark = bench.benchmark
cluster_toml = bench.cluster_toml
child_env = bench.child_env
run_cli = bench.run_cli
start_service = bench.start_service

# Keep the on-disk workload identical. This VM has limited space for the
# benchmark's additional free-space reserve after linking trial binaries.
arm_source = inspect.getsource(bench.run_arm).replace("peak_mib + 512", "peak_mib + 256")
arm_source = arm_source.replace("plus 512 MiB", "plus 256 MiB")
exec(arm_source, vars(bench))
bench_source = inspect.getsource(matrix.run_benchmark).replace(
    "(2 if enabled else 0)", '(getattr(args, "expected_rings", 2) if enabled else 0)'
)
exec(bench_source, vars(matrix))


def worker_child_env(overrides):
    def launch(stack, server, role, conf, state, log):
        original = bench.child_env
        if role == "worker":
            bench.child_env = lambda state: child_env(state) | overrides
        try:
            return start_service(stack, server, role, conf, state, log)
        finally:
            bench.child_env = original
    return launch


def run_benchmark(options, state, out, conf, ports, workload, threads, master, worker, startup, record):
    def memory():
        status = Path(f"/proc/{worker.pid}/status").read_text()
        return {field: int(re.search(rf"^{field}:\s+(\d+) kB", status, re.M)[1])
                for field in ("VmRSS", "RssAnon", "VmHWM")}

    record["worker_memory_before_kib"] = memory()
    matrix.run_benchmark(options, state, out, conf, ports, workload, threads,
                         master, worker, startup, record)
    record["worker_memory_after_kib"] = memory()
    record["worker_active_ring_fds"] = matrix.count_rings(worker.pid)
    if options.worker_env.get("CURVINE_BENCH_INLINE_WRITE") and record["worker_active_ring_fds"] <= 2:
        raise RuntimeError("per-thread write ring was not active")
    if path := options.worker_env.get("LD_PRELOAD"):
        if path not in Path(f"/proc/{worker.pid}/maps").read_text():
            raise RuntimeError(f"worker did not load {path}")
        record["worker_allocator_override"] = path


bench.benchmark = run_benchmark


def profile_cli(cmd, out, state, phase, timeout, record, worker=None):
    if worker is None or phase != "bench" or not args.profile:
        return run_cli(cmd, out, state, phase, timeout, record, worker)
    with tempfile.TemporaryDirectory(prefix="curvine-e2e-perf-") as directory, (
        out / "perf.stderr.log"
    ).open("wb") as log:
        temporary = Path(directory) / "sample.data"
        perf = subprocess.Popen(
            ["sudo", "-n", "perf", "record", "-e", "cpu-clock", "-F", "2499", "-p", str(worker.pid),
             "-o", str(temporary), "--", "sleep", "3"],
            cwd=state, stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            time.sleep(0.2)
            return run_cli(cmd, out, state, phase, timeout, record, worker)
        finally:
            if perf.wait(timeout=12) != 0:
                raise RuntimeError(f"perf record failed in {out}")
            with (out / "perf.txt").open("wb") as report:
                subprocess.run(
                    ["sudo", "-n", "perf", "report", "--stdio", "--percent-limit", "0.25",
                     "-i", str(temporary), "--sort", "comm,dso,symbol"],
                    stdout=report, stderr=log, check=True,
                )


def parse_arm(arm):
    name, server, enabled, *env = arm.split(",")
    if enabled not in ("on", "off", "pwrite", "cached"):
        raise ValueError(f"unrecognized backend {enabled}")
    binary = (BASE / "server" if server == "base" else Path(server)).resolve(strict=True)
    env = dict(setting.split("=", 1) for setting in env)
    return name, binary, enabled, env


def verify_alternate_routing(row, kind, arm):
    expected = {r["op"].removesuffix("_big"): r["bytes"] for r in row["results"]}
    observed = {op: result["delta_bytes"] for op, result in row["ring_bytes"].items()}
    if kind == "pwrite":
        expected["write"] = 0
    else:
        def cached_bytes(phase):
            data = (arm / (phase + ".prom")).read_text()
            match = re.search(r"^worker_io_cached_read_bytes (\d+)$", data, re.M)
            if match is None:
                raise RuntimeError(f"missing cached metrics: {arm}, {phase}")
            return int(match[1])
        before = next(phase for phase in ("before", "mounted", "startup")
                      if (arm / (phase + ".prom")).exists())
        hits = cached_bytes("after") - cached_bytes(before)
        row["cached_read_bytes"] = hits
        if hits < 0 or hits > expected["read"]:
            return
        expected["read"] -= hits
    if observed == expected:
        row.pop("reason", None)
        row["status"] = "verified"
        bench.save_json(arm / "trial.json", row)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, bench.interrupt)
    resource.setrlimit(resource.RLIMIT_CORE, (0, resource.getrlimit(resource.RLIMIT_CORE)[1]))
    parse = argparse.ArgumentParser()
    parse.add_argument("label")
    parse.add_argument("--mode", choices=("client", "fuse", "both"), default="both")
    parse.add_argument("--arm", action="append", required=True, type=parse_arm)
    parse.add_argument("--reps", type=int, default=2)
    parse.add_argument("--warmup", action="store_true")
    parse.add_argument("--clients", default="1,16")
    parse.add_argument("--workloads", default="throughput,mixed_throughput")
    parse.add_argument("--files", type=int, default=64)
    parse.add_argument("--file-mib", type=int, default=4)
    parse.add_argument("--mixed-mib", type=int, default=384)
    parse.add_argument("--cli", type=Path, default=BASE / "cv")
    parse.add_argument("--fuse", type=Path, default=BASE / "fuse")
    parse.add_argument("--profile", action="store_true")
    args = parse.parse_args()
    args.startup_timeout = 30
    args.timeout = 70
    args.mixed_seconds = 30
    output = RUN / args.label
    output.mkdir()
    bench.save_json(output / "run.json", dict(argv=sys.argv, kernel=os.uname().release,
                                                 cpus=len(os.sched_getaffinity(0))))
    bench.run_cli = profile_cli
    modes = ("client", "fuse") if args.mode == "both" else (args.mode,)
    cells = [(mode, w, int(t)) for mode in modes for w in args.workloads.split(",")
             for t in args.clients.split(",")]
    if any(workload not in bench.WORKLOADS or threads < 1 or args.files % threads
           for _, workload, threads in cells):
        raise ValueError("workload must be valid and clients must divide the file count")
    with (output / "rows.jsonl").open("w") as results:
        for rep in range(0 if args.warmup else 1, args.reps + 1):
            order = cells[:]
            random.Random(791 + rep // 2).shuffle(order)
            if rep % 2 == 0:
                order.reverse()
            for idx, (mode, workload, threads) in enumerate(order):
                pair = output / f"{rep:02}-{mode}-{workload}-p{threads}"
                pair.mkdir()
                ports = bench.allocate_ports()
                arms = args.arm[:]
                shift = (rep + idx // 2) % len(arms)
                arms = arms[shift:] + arms[:shift]
                if rep % 2 == 0:
                    arms.reverse()
                for name, binary, kind, env in arms:
                    conf = SimpleNamespace(**(vars(args) | {"mode": mode, "server": binary,
                                                           "worker_env": env,
                                                           "expected_rings": int(env.get("CURVINE_BENCH_RINGS", 2))}))
                    bench.cluster_toml = lambda p, enabled: cluster_toml(p, enabled) + (
                        matrix.MOUNT_SETTINGS if mode == "fuse" else ""
                    )
                    bench.start_service = worker_child_env(env)
                    arm = pair / name
                    row = bench.run_arm(conf, arm, ports, workload, threads, kind != "off")
                    if kind in ("cached", "pwrite") and row["status"] in ("verified", "unverified"):
                        row["status"] = "unverified"
                        row["reason"] = f"{kind} byte routing failed verification"
                        verify_alternate_routing(row, kind, arm)
                    row.update(repetition=rep, mode=mode, pair=pair.name, arm=name, profile=args.profile)
                    print(json.dumps(row), file=results, flush=True)
                    value = " ".join(f"{r['op']} {r['value']:.0f}" for r in row.get("results", []))
                    print(f"{pair.name}/{name} {row['status']} {row.get('reason', value)}", flush=True)
                    if row["status"] != "verified":
                        raise RuntimeError(f"failed verification: {pair / name / 'trial.json'}")
