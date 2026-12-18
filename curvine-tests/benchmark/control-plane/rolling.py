#!/usr/bin/env python3
"""Roll three journal-enabled masters, a worker and two real client binaries."""
import argparse
import contextlib
import os
from pathlib import Path
import subprocess
import tempfile
import time

from run import child, network, shutdown


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("old-server", "new-server", "old-client", "new-client", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(exist_ok=False)
    uid, gid = int(os.environ["SUDO_UID"]), int(os.environ["SUDO_GID"])
    os.chown(args.output, uid, gid)
    with tempfile.TemporaryDirectory(dir=args.output) as store, network() as ns, contextlib.ExitStack() as stack:
        os.chown(store, uid, gid)
        clients, servers = ns
        peers = ", ".join(f'{{id={i+1},hostname="192.0.2.1",port={9101+i*10},snapshot_port={9102+i*10}}}' for i in range(3))
        masters = ", ".join(f'{{hostname="192.0.2.1",port={9100+i*10}}}' for i in range(3))
        procs = {}
        generation = 0
        log = stack.enter_context((args.output / "probes.log").open("w"))

        def config(i, mode, fresh=False):
            legacy = str(mode == "dual-orpc").lower()
            dual = (f'\n[master.grpc]\ndual_port_offset=1000\n[journal.grpc]\ndual_port_offset=1000\nuse_legacy_orpc={legacy}\n'
                    '[worker.grpc]\ndual_port_offset=1000\n'
                    f'[client.grpc]\ndual_port_offset=1000\nuse_legacy_orpc={legacy}\n') if mode != "old" else ""
            return f'''format_master={str(fresh).lower()}
format_worker=false
[master]
hostname="192.0.2.1"
rpc_port={9100+i*10}
web_port={9103+i*10}
io_threads=2
worker_threads=2
meta_dir="{store}/meta-{i}"
heartbeat_interval="500ms"
log={{level="warn", log_dir="stdout"}}
[journal]
enable=true
hostname="192.0.2.1"
rpc_port={9101+i*10}
snapshot_rpc_port={9102+i*10}
journal_addrs=[{peers}]
journal_dir="{store}/journal-{i}"
io_threads=2
worker_threads=2
raft_tick_interval_ms=100
raft_heartbeat_tick=1
[worker]
hostname="192.0.2.1"
data_dir=["[DISK]{store}/worker"]
dir_reserved="0"
io_threads=2
worker_threads=2
log={{level="warn", log_dir="stdout"}}
[client]
hostname="192.0.2.2"
master_addrs=[{masters}]
io_threads=2
worker_threads=2
conn_timeout_ms=500
rpc_timeout_ms=2000
rpc_retry_max_duration_ms=3000
{dual}'''

        def start(role, i, mode):
            nonlocal generation
            key = (role, i)
            if key in procs:
                before = procs[key]
                before.terminate()
                if before.wait(20):
                    raise RuntimeError(f"{role} {i} failed graceful shutdown")
            path = args.output / f"{generation}-{role}-{i}.toml"
            path.write_text(config(i, mode, key not in procs))
            output = stack.enter_context(path.with_suffix(".log").open("w"))
            proc = child(servers, args.old_server if mode == "old" else args.new_server, "--service", role,
                         "--conf", str(path), stdout=output, stderr=subprocess.STDOUT)
            stack.callback(shutdown, proc)
            procs[key] = proc
            generation += 1

        def probe(binary, mode, action, name, value):
            path = args.output / ("client-" + mode + ".toml")
            path.write_text(config(0, mode))
            proc = child(clients, binary, str(path), action, name, value, stdout=log, stderr=log)
            try:
                return proc.wait(15) == 0
            finally:
                shutdown(proc)

        def eventually(binary, mode, action, name, value):
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                if any(p.poll() is not None for p in procs.values()):
                    raise RuntimeError("cluster process exited; inspect component logs")
                if probe(binary, mode, action, name, value):
                    return
                time.sleep(0.5)
            raise RuntimeError(f"{mode} {action} failed for {name}")

        written = {}

        def mark(phase, writer, writer_mode, reader, reader_mode):
            deadline = time.monotonic() + 50
            attempt = 0
            while True:
                path = f"/roll-{phase}-{attempt}"
                if probe(writer, writer_mode, "put", path, phase):
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"write failed after rolling phase {phase}")
                attempt += 1
                time.sleep(0.5)
            written[phase] = path
            eventually(reader, reader_mode, "get", path, phase)
            print(phase, "PASS", flush=True)

        for i in range(3):
            start("master", i, "old")
        start("worker", 0, "old")
        mark("baseline", args.old_client, "old", args.new_client, "dual-orpc")
        for i in range(3):
            start("master", i, "dual-orpc")
            mark(f"upgrade-{i}", args.old_client, "old", args.new_client, "dual-orpc")
        start("worker", 0, "dual-orpc")
        mark("old-writes", args.old_client, "old", args.new_client, "dual-grpc")
        mark("new-writes", args.new_client, "dual-grpc", args.old_client, "old")
        for i in range(3):
            start("master", i, "dual-grpc")
            mark(f"grpc-journal-{i}", args.new_client, "dual-grpc", args.old_client, "old")
        start("worker", 0, "dual-grpc")
        mark("grpc-worker", args.new_client, "dual-grpc", args.old_client, "old")
        start("worker", 0, "dual-orpc")
        for i in range(3):
            start("master", i, "dual-orpc")
            mark(f"orpc-journal-{i}", args.new_client, "dual-orpc", args.old_client, "old")
        start("worker", 0, "old")
        for i in range(3):
            start("master", i, "old")
            eventually(args.old_client, "old", "get", written["new-writes"], "new-writes")
        mark("downgraded", args.old_client, "old", args.new_client, "dual-orpc")


if __name__ == "__main__":
    main()
