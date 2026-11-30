"""Run the normal SDK workloads on a second host using native Curvine TCP."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location(
    "paired", Path(__file__).resolve().parents[3] / "worker-io-uring-paired.py")
paired = importlib.util.module_from_spec(spec)
spec.loader.exec_module(paired)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bin_dir", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--worker-address", required=True)
    parser.add_argument("--client-address", required=True)
    parser.add_argument("--ssh-host", required=True)
    parser.add_argument("--ssh-control", type=Path)
    parser.add_argument("--remote-cli", required=True)
    parser.add_argument("--client-cpus", default="0-11")
    parser.add_argument("--pairs", type=int, default=6)
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--cells", nargs="+", choices=["client-4-read-64", "client-128-read-64",
                                                      "client-128-write-1"], default=["client-4-read-64"])
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True)
    bins = args.bin_dir.resolve()
    ssh = ["/usr/bin/ssh", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes"]
    if args.ssh_control:
        ssh.extend(["-S", str(args.ssh_control.resolve())])
    ssh.extend(["--", args.ssh_host])

    def remote(argv, **options):
        return subprocess.run([*ssh, shlex.join(argv)], check=True, **options)

    with (bins / "curvine-cli").open("rb") as f:
        cli_hash = hashlib.file_digest(f, "sha256").hexdigest()
    remote_hash = remote(["sha256sum", "--", args.remote_cli], capture_output=True, text=True).stdout.split()[0]
    if remote_hash != cli_hash:
        raise RuntimeError("The client executable differs between hosts")

    directory = remote(["mktemp", "-d", "/var/tmp/curvine-cross-host.XXXXXX"],
                       capture_output=True, text=True).stdout.strip()
    if not re.fullmatch(r"/var/tmp/curvine-cross-host\.[A-Za-z0-9]{6}", directory):
        raise RuntimeError("Unexpected remote scratch directory")
    conf = directory + "/cluster.toml"
    run_cli = paired.bench.run_cli

    def remote_cli(cmd, trial, state, phase, timeout, record, worker=None):
        argv = list(cmd[1:])
        index = argv.index("--conf") + 1
        if phase == "prefill":
            config = Path(argv[index]).read_text()
            # The harness adds pipeline depth immediately after the client table header.
            header, client = config.split("[client]\n", 1)
            old = f'hostname = "{args.worker_address}"'
            if old not in client.split("[cli]", 1)[0]:
                raise ValueError("Missing client hostname in generated configuration")
            config = header + "[client]\n" + client.replace(old, f'hostname = "{args.client_address}"', 1)
            remote(["sh", "-c", 'cat > "$1"', "bench", conf], input=config.encode())
        argv[index] = conf
        command = ["env", "-i", "PATH=/usr/bin:/bin", f"HOME={directory}", f"TMPDIR={directory}",
                   "LC_ALL=C", "TZ=UTC", "taskset", "-c", args.client_cpus, args.remote_cli, *argv]
        # An in-flight file or the initial 256 MiB prefill can take longer
        # on a slow link. The CLI's timed interval is unchanged.
        return run_cli([*ssh, shlex.join(command)], trial, state, phase, max(timeout, 300), record, worker)

    paired.bench.HOST = args.worker_address
    paired.bench.run_cli = remote_cli
    settings = SimpleNamespace(server=bins / "curvine-server", cli=bins / "curvine-cli",
                               seconds=args.seconds, prefill_threads=8)
    try:
        manifest = dict(client_sha256=cli_hash, worker_kernel=os.uname().release,
                        client_kernel=remote(["uname", "-r"], capture_output=True, text=True).stdout.strip(),
                        worker_cpus=sorted(os.sched_getaffinity(0)), client_cpus=args.client_cpus,
                        pairs=args.pairs, seconds=args.seconds, cells=args.cells, prefill_threads=8,
                        transport="Native Curvine TCP between hosts. SSH launches the remote CLI.")
        paired.bench.save_json(out / "manifest.json", manifest)
        with (out / "runs.jsonl").open("x") as rows:
            for pair in range(1, args.pairs + 1):
                for i, cell in enumerate(args.cells):
                    ports = paired.bench.allocate_ports()
                    first = (pair + i) % 2 == 0
                    for enabled in (first, not first):
                        row = paired.measure(settings, out, pair, enabled, cell, ports)
                        print(json.dumps(row), file=rows, flush=True)
                        print(pair, cell, enabled, row["result"]["value"], flush=True)
    finally:
        remote(["rm", "-f", "--", conf])
        remote(["rmdir", "--", directory])


if __name__ == "__main__":
    main()
