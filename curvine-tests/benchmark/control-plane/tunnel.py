#!/usr/bin/env python3
"""Run a real gRPC mTLS client and an old ORPC client through independent mTLS endpoints."""
import argparse
import contextlib
import os
from pathlib import Path
import subprocess
import tempfile
import time

from run import child, network, run, shutdown


def identities(folder):
    def command(*args):
        subprocess.run(["openssl", *args], cwd=folder, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    command("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.crt",
            "-days", "1", "-subj", "/CN=Curvine test CA", "-addext", "basicConstraints=critical,CA:TRUE")
    for name, usage in (("master.example", "serverAuth"), ("client.example", "clientAuth")):
        command("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}", "-keyout", name + ".key", "-out", name + ".csr")
        (folder / "ext").write_text(f"subjectAltName=DNS:{name}\nextendedKeyUsage={usage}\n")
        command("x509", "-req", "-in", name + ".csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-days", "1",
                "-extfile", "ext", "-out", name + ".crt")
    for f in folder.iterdir():
        os.chown(f, int(os.environ["SUDO_UID"]), int(os.environ["SUDO_GID"]))
        f.chmod(0o600)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("server", "old-client", "new-client", "stunnel", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(exist_ok=False)
    uid, gid = int(os.environ["SUDO_UID"]), int(os.environ["SUDO_GID"])
    os.chown(args.output, uid, gid)
    with tempfile.TemporaryDirectory(dir=args.output) as temp, network() as ns, contextlib.ExitStack() as stack:
        folder = Path(temp)
        os.chown(folder, uid, gid)
        identities(folder)
        clients, servers = ns
        log = stack.enter_context((args.output / "probes.log").open("w"))
        def write(name, body):
            path = folder / name
            path.write_text(body)
            os.chown(path, uid, gid)
            return path

        def start(ns, binary, *argv):
            p = child(ns, binary, *argv, stdout=log, stderr=log)
            stack.callback(shutdown, p)
            return p

        common = f"""foreground = yes
pid =
debug = warning
CAfile = {folder}/ca.crt
verifyChain = yes
sslVersionMin = TLSv1.2
"""
        front = common + f"""cert = {folder}/master.example.crt
key = {folder}/master.example.key
checkHost = client.example
requireCert = yes
[master-orpc]
accept = 192.0.2.1:8995
connect = 127.0.0.1:17195
[worker-orpc]
accept = 192.0.2.1:18997
connect = 127.0.0.1:17197
"""
        backend = common + f"""client = yes
cert = {folder}/client.example.crt
key = {folder}/client.example.key
checkHost = master.example
[master-orpc]
accept = 127.0.0.1:18195
connect = 192.0.2.1:8995
[worker-orpc]
accept = 127.0.0.1:18197
connect = 192.0.2.1:18997
"""
        start(servers, args.stunnel, str(write("server.conf", front)))
        start(clients, args.stunnel, str(write("client.conf", backend)))
        conf = f'''format_master=true
format_worker=true
[master]
hostname="192.0.2.1"
meta_dir="{folder}/meta"
log={{level="info",log_dir="stdout"}}
[journal]
enable=false
hostname="192.0.2.1"
journal_addrs=[{{id=1,hostname="192.0.2.1",port=8996}}]
journal_dir="{folder}/journal"
[worker]
hostname="192.0.2.1"
data_dir=["[DISK]{folder}/data"]
dir_reserved="0"
log={{level="info",log_dir="stdout"}}
[client]
hostname="192.0.2.2"
master_addrs=[{{hostname="192.0.2.1",port=8995}}]
conn_timeout_ms=500
rpc_timeout_ms=2000
rpc_retry_max_duration_ms=2500
'''
        grpc_server = f'''dual_port_offset=100
tls_enabled=true
require_client_auth=true
ca_cert_path="{folder}/ca.crt"
server_cert_path="{folder}/master.example.crt"
server_key_path="{folder}/master.example.key"
'''
        grpc_client = f'''[client.grpc]
dual_port_offset=100
tls_enabled=true
domain_name="master.example"
ca_cert_path="{folder}/ca.crt"
client_cert_path="{folder}/client.example.crt"
client_key_path="{folder}/client.example.key"
'''
        dual = (f"[master.grpc]\nlegacy_tunnel_port=17195\n{grpc_server}"
                f"[worker.grpc]\nlegacy_tunnel_port=17197\n{grpc_server}")
        normal = write("new.toml", conf + dual + grpc_client)
        old = write("old.toml", conf.replace('master_addrs=[{hostname="192.0.2.1",port=8995}]',
                                             'master_addrs=[{hostname="127.0.0.1",port=18195}]'))
        fallback = write("fallback.toml", conf + dual + grpc_client +
                         'use_legacy_orpc=true\nlegacy_tunnels={"192.0.2.1:8995"=18195}\n')
        processes = []
        for role, port in (("master", 9095), ("worker", 9005)):
            component_log = stack.enter_context((args.output / (role + ".log")).open("w"))
            proc = child(servers, args.server, "--service", role, "--conf", str(normal), stdout=component_log, stderr=component_log)
            stack.callback(shutdown, proc)
            processes.append(proc)
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"{role} exited {proc.returncode}")
                if f"192.0.2.1:{port}" in run("ip", "netns", "exec", servers, "ss", "-H", "-ntl"):
                    break
                time.sleep(0.2)
            else:
                raise RuntimeError(f"{role} failed to bind port {port}")

        def probe(binary, config, action, path, value):
            proc = child(clients, binary, str(config), action, path, value, stdout=log, stderr=log)
            try:
                return proc.wait(15) == 0
            finally:
                shutdown(proc)

        deadline = time.monotonic() + 60
        attempt = 0
        while time.monotonic() < deadline:
            if any(p.poll() is not None for p in processes):
                raise RuntimeError("secured cluster exited; inspect probes.log")
            name = f"/from-legacy-{attempt}"
            if probe(args.old_client, old, "put", name, "old via mTLS"):
                break
            attempt += 1
            time.sleep(0.5)
        else:
            raise RuntimeError("old client did not complete a write through mTLS")
        assert probe(args.new_client, normal, "get", name, "old via mTLS")
        assert probe(args.new_client, normal, "put", "/from-grpc", "gRPC mTLS")
        assert probe(args.old_client, old, "get", "/from-grpc", "gRPC mTLS")
        assert probe(args.new_client, fallback, "get", "/from-grpc", "gRPC mTLS")
        assert probe(args.old_client, old, "worker-query", "127.0.0.1", "18197")
        assert not probe(args.old_client, old, "worker-query", "192.0.2.1", "8997")
        bindings = run("ip", "netns", "exec", servers, "ss", "-H", "-ntl")
        for port in (17195, 17197):
            endpoints = [line.split()[3] for line in bindings.splitlines() if line.split()[3].endswith(f":{port}")]
            assert endpoints == [f"127.0.0.1:{port}"], endpoints
        print("Worker control succeeded through mTLS and was rejected on its public data listener.", flush=True)
        print("Old ORPC tunnel, native gRPC mTLS and explicit tunneled fallback passed.", flush=True)
        # A client that trusts the CA but supplies no identity cannot make an
        # application request through the same remote listener.
        anonymous = backend.replace(f"cert = {folder}/client.example.crt\nkey = {folder}/client.example.key\n", "")
        anonymous = anonymous.split("[worker-orpc]")[0].replace("18195", "18196")
        anonymous_proc = start(clients, args.stunnel, str(write("anonymous.conf", anonymous)))
        for _ in range(40):
            if "127.0.0.1:18196" in run("ip", "netns", "exec", clients, "ss", "-H", "-ntl"):
                break
            if anonymous_proc.poll() is not None:
                raise RuntimeError("anonymous tunnel exited")
            time.sleep(0.05)
        else:
            raise RuntimeError("anonymous tunnel did not bind")
        bad = write("anonymous.toml", old.read_text().replace("18195", "18196"))
        assert not probe(args.old_client, bad, "get", "/from-grpc", "gRPC mTLS")
        print("The legacy mTLS frontend rejected the client without an identity.", flush=True)


if __name__ == "__main__":
    main()
