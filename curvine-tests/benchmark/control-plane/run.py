#!/usr/bin/env python3
"""Compare native clients on Linux using two isolated network namespaces."""
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import time


def run(*args):
    return subprocess.check_output(args, text=True)


@contextlib.contextmanager
def network():
    suffix = str(os.getpid())
    client, server = "cvbench-c" + suffix, "cvbench-s" + suffix
    with contextlib.ExitStack() as stack:
        for name in (client, server):
            run("ip", "netns", "add", name)
            stack.callback(subprocess.run, ["ip", "netns", "del", name], check=True)
            run("ip", "-n", name, "link", "set", "lo", "up")
        run("ip", "-n", client, "link", "add", "bench0", "type", "veth",
            "peer", "name", "bench1", "netns", server)
        for ns, dev, address in [(client, "bench0", "192.0.2.2/30"), (server, "bench1", "192.0.2.1/30")]:
            run("ip", "-n", ns, "addr", "add", address, "dev", dev)
            run("ip", "-n", ns, "link", "set", dev, "up")
            run("ip", "netns", "exec", ns, "ethtool", "-K", dev, "tso", "off", "gso", "off", "gro", "off")
            run("ip", "netns", "exec", ns, "sysctl", "-qw", "net.ipv6.conf." + dev + ".disable_ipv6=1")
        yield client, server


def cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def resources(pid):
    rss = int(next(line for line in Path(f"/proc/{pid}/status").read_text().splitlines()
                   if line.startswith("VmRSS:")).split()[1])
    sockets = set()
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            target = os.readlink(fd)
        except FileNotFoundError:
            continue
        if target.startswith("socket:["):
            sockets.add(target[8:-1])
    connections = 0
    for proto in ("tcp", "tcp6"):
        for line in Path(f"/proc/{pid}/net/{proto}").read_text().splitlines()[1:]:
            fields = line.split()
            connections += fields[3] == "01" and fields[9] in sockets
    return rss, connections


def wire(ns):
    data = json.loads(run("ip", "-n", ns, "-j", "-s", "link", "show", "bench0"))[0]["stats64"]
    return {key: data[key]["bytes"] for key in ("rx", "tx")}


def shutdown(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def child(ns, binary, *args, **kwargs):
    uid, gid = os.environ["SUDO_UID"], os.environ["SUDO_GID"]
    return subprocess.Popen(["ip", "netns", "exec", ns, "setpriv", "--reuid", uid,
                             "--regid", gid, "--clear-groups", str(binary), *args],
                            text=True, **kwargs)


def trial(client_ns, binary, config, role_pids, op, count, concurrency, prefix, log):
    with contextlib.ExitStack() as stack:
        proc = child(client_ns, binary, str(config), op, str(count), str(concurrency), prefix,
                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log)
        stack.callback(shutdown, proc)
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            if not select.select([proc.stdout], [], [], 2)[0]:
                continue
            line = proc.stdout.readline()
            if line.strip() == "READY":
                break
            if not line:
                raise RuntimeError(f"{op} setup failed, client exit {proc.wait()}")
        else:
            raise TimeoutError("client setup")
        pids = {**role_pids, "client": proc.pid}
        peak = {role: list(resources(pid)) for role, pid in pids.items()}
        before = {role: cpu(pid) for role, pid in pids.items()}
        start_wire = wire(client_ns)
        proc.stdin.write("go\n")
        proc.stdin.flush()
        deadline = time.monotonic() + 240
        while not select.select([proc.stdout], [], [], 0.02)[0]:
            if time.monotonic() >= deadline:
                raise TimeoutError(op)
            for role, pid in pids.items():
                peak[role] = list(map(max, peak[role], resources(pid)))
        result = json.loads(proc.stdout.readline())
        end_wire = wire(client_ns)
        for role, pid in pids.items():
            peak[role] = list(map(max, peak[role], resources(pid)))
        result["roles"] = {role: {"cpu_seconds": round(cpu(pid) - before[role], 6),
                                   "rss_kib": peak[role][0], "established_tcp": peak[role][1]}
                           for role, pid in pids.items()}
        result["interface_bytes"] = {key: end_wire[key] - start_wire[key] for key in start_wire}
        result["op"] = op
        proc.stdin.write("done\n")
        proc.stdin.flush()
        if proc.wait(10):
            raise RuntimeError("client failed after measurement")
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("master", "worker", "client", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--old-client", type=Path, help="exercise a second client concurrently on a dual cluster")
    parser.add_argument("--dual", action="store_true")
    parser.add_argument("--legacy-client", action="store_true")
    parser.add_argument("--legacy-worker", action="store_true")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--count", type=int, default=512)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--stress", type=int, default=10000, help="concurrent status and lease requests, 0 disables")
    args = parser.parse_args()
    if os.geteuid() != 0 or "SUDO_UID" not in os.environ:
        parser.error("run with sudo for network namespaces; workload processes drop privileges")
    if min(args.repeat, args.count, args.concurrency) < 1 or args.stress < 0:
        parser.error("invalid workload size")
    args.output.mkdir(exist_ok=False)
    uid, gid = int(os.environ["SUDO_UID"]), int(os.environ["SUDO_GID"])
    os.chown(args.output, uid, gid)
    with tempfile.TemporaryDirectory(prefix="cluster-", dir=args.output) as storage, network() as namespaces, contextlib.ExitStack() as stack:
        client_ns, server_ns = namespaces
        os.chown(storage, uid, gid)
        config = f"""format_master = true
format_worker = true
[master]
hostname = "192.0.2.1"
meta_dir = "{storage}/meta"
io_threads = 4
worker_threads = 4
log = {{ level = "warn", log_dir = "stdout" }}
[journal]
enable = false
hostname = "192.0.2.1"
journal_dir = "{storage}/journal"
journal_addrs = [{{ id = 1, hostname = "192.0.2.1", port = 8996 }}]
[worker]
hostname = "192.0.2.1"
dir_reserved = "0"
data_dir = ["[DISK]{storage}/data"]
io_threads = 4
worker_threads = 4
log = {{ level = "warn", log_dir = "stdout" }}
[client]
hostname = "192.0.2.2"
master_addrs = [{{ hostname = "192.0.2.1", port = 8995 }}]
io_threads = 4
worker_threads = 4
"""
        dual = "\n[master.grpc]\ndual_port_offset = 100\n[worker.grpc]\ndual_port_offset = 100\n" if args.dual else ""
        configs = {}
        for role, legacy in (("client", args.legacy_client), ("worker", args.legacy_worker), ("master", args.legacy_worker)):
            path = args.output / (role + ".toml")
            offset = "dual_port_offset = 100\n" if args.dual else ""
            client_options = "\n[client.grpc]\n" + offset + "use_legacy_orpc = " + str(legacy).lower() + "\n" if offset or legacy else ""
            path.write_text(config + dual + client_options)
            configs[role] = path
        procs = {}
        for role in ("master", "worker"):
            log = stack.enter_context((args.output / (role + ".log")).open("w"))
            proc = child(server_ns, getattr(args, role), "--service", role, "--conf", str(configs[role]),
                         stdout=log, stderr=subprocess.STDOUT)
            stack.callback(shutdown, proc)
            procs[role] = proc
        pids = {role: proc.pid for role, proc in procs.items()}
        log = stack.enter_context((args.output / "client.log").open("w"))
        # Allocation exercises worker registration as well as leader readiness.
        for i in range(30):
            if any(p.poll() is not None for p in procs.values()):
                raise RuntimeError("cluster startup failed; inspect the component logs")
            try:
                warm = trial(client_ns, args.client, configs["client"], pids, "allocate", 1, 1, f"/warm-{i}", log)
                if warm.get("failed", 0):
                    time.sleep(1)
                    continue
                break
            except (RuntimeError, ValueError, BrokenPipeError):
                time.sleep(1)
        else:
            raise RuntimeError("worker registration did not finish")
        output = stack.enter_context((args.output / "results.jsonl").open("w"))
        for n in range(args.repeat):
            for op in ("status", "allocate", "lease", "write-setup", "heartbeat"):
                row = trial(client_ns, args.client, configs["client"], pids, op, args.count, args.concurrency, f"/run-{n}-{op}", log)
                print(json.dumps(row), file=output, flush=True)
                if row["failed"]:
                    raise RuntimeError(f"{op} had {row['failed']} errors; exclude this trial from the comparison")
        if args.stress:
            for op in ("status", "lease"):
                row = trial(client_ns, args.client, configs["client"], pids, op, args.stress, args.stress, "/stress", log)
                print(json.dumps(row), file=output, flush=True)
                if row["failed"]:
                    raise RuntimeError(f"{op} failed under stress; inspect results.jsonl")
        if args.old_client:
            for origin, writer, reader in (("old", args.old_client, args.client), ("new", args.client, args.old_client)):
                path = "/cross-version-" + origin
                content = "written-by-" + origin
                for action, binary in (("put", writer), ("get", reader)):
                    probe = child(client_ns, binary, str(configs["client"]), action, path, content, stdout=log, stderr=log)
                    try:
                        if probe.wait(60):
                            raise RuntimeError(f"{origin} writer and opposite reader failed at {action}")
                    finally:
                        shutdown(probe)
                print(json.dumps({"cross_version_write_read": origin, "result": "pass"}), file=output, flush=True)
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                runs = [pool.submit(trial, client_ns, binary, configs["client"], pids, "write-setup", args.count,
                                    args.concurrency, "/mixed-" + name, log)
                        for name, binary in [("old", args.old_client), ("new", args.client)]]
                for task in runs:
                    row = task.result()
                    row["overlap"] = True
                    print(json.dumps(row), file=output, flush=True)
                    if row["failed"]:
                        raise RuntimeError("overlapping clients failed; inspect results.jsonl")


if __name__ == "__main__":
    main()
