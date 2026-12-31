#!/usr/bin/env python3
# Copyright 2025 OPPO.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Real-mount hot-reload handoff assertions for T-HR-01..09.

Runs against an isolated private FUSE mount and an isolated config/state_dir
under a temporary directory. Each scenario mounts a unique backend subtree
under ``/curvine-fuse-handoff-tests`` and cleans up only that subtree. Mount
I/O runs in a dedicated worker process so parent-side deadlines can kill a
blocked filesystem call, stop the daemon, and unmount/clean up. Non-root users
re-exec themselves in a private user+mount namespace (``unshare -Urm``); CI
runs as root in a privileged container and mounts directly.

The master endpoint and binary can be supplied externally: ``--master-addrs``
(or ``CURVINE_FUSE_TEST_MASTER``), ``--master-conf`` (client master_addrs from
a curvine-cluster.toml), and ``--binary`` (or ``CURVINE_FUSE_BIN``). Pass
``--json`` to write a cvtest-compatible result payload.
"""

import argparse
import ctypes
import errno
import fcntl
import glob
import json
import multiprocessing
import os
import pickle
import re
import resource
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

STATE_FILE_PATTERN = "curvine_fuse_state_*.data"
DEFAULT_MASTER_ADDR = "localhost:8995"
MASTER_ADDR = os.environ.get("CURVINE_FUSE_TEST_MASTER", DEFAULT_MASTER_ADDR)
NS_GUARD_ENV = "CURVINE_FUSE_HANDOFF_NS"
ROOT_PREFIX = "curvine_fuse_handoff_"
HANDOFF_BACKEND_ROOT = "/curvine-fuse-handoff-tests"
MOUNT_IO_TIMEOUT = 10.0
MAX_IPC_FRAME = 64 * 1024 * 1024
KB_SIZE = 1024


def log(message):
    print(message, flush=True)


def assert_true(condition, message):
    if not condition:
        raise AssertionError(message)


def wait_until(predicate, timeout, interval=0.05, description="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {description}")


def ensure_mount_namespace():
    if os.environ.get(NS_GUARD_ENV) == "1" or os.geteuid() == 0:
        return
    unshare = shutil.which("unshare")
    if not unshare:
        raise RuntimeError(
            "non-root real-mount test requires unshare (util-linux); "
            "run it as root or in a privileged container"
        )
    env = os.environ.copy()
    env[NS_GUARD_ENV] = "1"
    os.execvpe(
        unshare,
        [unshare, "-Urm", sys.executable, os.path.abspath(__file__), *sys.argv[1:]],
        env,
    )


def _strip_toml_comment(line):
    quote = None
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and quote == '"':
            escaped = True
            continue
        if quote:
            if ch == quote:
                quote = None
            continue
        if ch in ('"', "'"):
            quote = ch
        elif ch == "#":
            return line[:idx]
    return line


def _toml_bracket_delta(text):
    depth = 0
    quote = None
    escaped = False
    for ch in text:
        if escaped:
            escaped = False
            continue
        if ch == "\\" and quote == '"':
            escaped = True
            continue
        if quote:
            if ch == quote:
                quote = None
            continue
        if ch in ('"', "'"):
            quote = ch
        elif ch in "[{":
            depth += 1
        elif ch in "]}":
            depth -= 1
    return depth


def parse_master_addrs_from_conf(path):
    conf_path = Path(path).expanduser()
    if not conf_path.is_file():
        raise RuntimeError(f"master config not found: {path}")
    lines = conf_path.read_text(encoding="utf-8").splitlines()
    in_client = False
    entry_started = False
    collected = []
    depth = 0
    for raw in lines:
        line = _strip_toml_comment(raw).strip()
        if not line:
            continue
        if not entry_started:
            header = re.match(r"^\[([^\[\]]+)\]$", line)
            if header:
                in_client = header.group(1).strip() == "client"
                continue
            if not in_client:
                continue
            match = re.match(r"^master_addrs\s*=\s*(.+)$", line)
            if not match:
                continue
            entry_started = True
            value = match.group(1)
        else:
            value = line
        collected.append(value)
        depth += _toml_bracket_delta(value)
        if depth <= 0:
            break
    if not collected:
        return []
    block = "\n".join(collected)
    addrs = []
    for obj in re.finditer(r"\{([^{}]*)\}", block):
        body = obj.group(1)
        host = re.search(
            r"\b(?:hostname|host_name|host)\s*=\s*[\"']([^\"']+)[\"']", body
        )
        port = re.search(r"\bport\s*=\s*(\d+)", body)
        if host and port:
            addrs.append(f"{host.group(1)}:{port.group(1)}")
    return addrs


def resolve_master_addrs(args):
    if args.master_addrs:
        value = args.master_addrs.strip()
        if not value:
            raise RuntimeError("--master-addrs must not be empty")
        return value
    conf = args.master_conf or os.environ.get("CURVINE_FUSE_TEST_CONF")
    if conf:
        addrs = parse_master_addrs_from_conf(conf)
        if not addrs:
            raise RuntimeError(
                f"no [client] master_addrs entries found in config: {conf}"
            )
        return ",".join(addrs)
    env = os.environ.get("CURVINE_FUSE_TEST_MASTER")
    if env and env.strip():
        return env.strip()
    return DEFAULT_MASTER_ADDR


def resolve_binary(binary_override=None):
    override = binary_override or os.environ.get("CURVINE_FUSE_BIN")
    if override:
        path = Path(override).expanduser().resolve()
        if path.is_file() and os.access(path, os.X_OK):
            return path
        raise RuntimeError(f"curvine-fuse binary is not executable: {override}")

    repo = Path(__file__).resolve().parents[3]
    candidates = [
        repo / "target" / "debug" / "curvine-fuse",
        repo / "target" / "release" / "curvine-fuse",
        repo / "build" / "dist" / "lib" / "curvine-fuse",
        Path("/usr/local/bin/curvine-fuse"),
        Path("/usr/bin/curvine-fuse"),
    ]
    found = shutil.which("curvine-fuse")
    if found:
        candidates.append(Path(found))
    for candidate in candidates:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate.resolve()
    raise RuntimeError(
        "curvine-fuse binary not found; pass --binary, set CURVINE_FUSE_BIN, "
        "or build target/debug/curvine-fuse"
    )


def write_json_atomic(path, payload):
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, target)


def build_payload(
    *,
    suite,
    results,
    binary,
    master_addrs,
    duration_ms,
    return_code,
    log_file,
    error=None,
    finished=True,
):
    passed = sum(1 for item in results if item["status"] == "PASSED")
    failed = sum(1 for item in results if item["status"] == "FAILED")
    total = len(results)
    if error or not finished:
        status = "error"
    elif passed == total and total > 0:
        status = "completed"
    else:
        status = "completed_with_failures"
    success_rate = round(passed * 100.0 / total, 2) if total else 0.0
    payload = {
        "tool": "fuse",
        "suite": suite,
        "status": status,
        "return_code": return_code,
        "log_file": log_file,
        "duration_ms": int(duration_ms),
        "passed_count": passed,
        "failed_count": failed,
        "skipped_count": 0,
        "total_count": total,
        "success_rate": success_rate,
        "counts": {
            "passed": passed,
            "failed": failed,
            "skipped": 0,
            "total": total,
        },
        "test_cases": [dict(item) for item in results],
        "binary": str(binary) if binary else "",
        "master_addrs": master_addrs or "",
    }
    if error:
        payload["error"] = error
    return payload


def copy_binary(source, dest):
    shutil.copyfile(source, dest)
    os.chmod(dest, 0o755)


def generate_data(size):
    pattern = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789" * ((size // 36) + 1)
    return pattern[:size]


def is_mountpoint(path):
    return bool(mount_entries(path))


def mount_entries(path):
    target = os.path.abspath(os.fspath(path))
    entries = []
    with open("/proc/self/mountinfo", "r") as handle:
        for line in handle:
            before = line.split(" - ", 1)[0].split()
            if len(before) >= 5:
                mnt = re.sub(
                    r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), before[4]
                )
                if mnt == target:
                    entries.append(line.strip())
    return entries


def process_pids_for_mount(mnt):
    needle = os.path.abspath(os.fspath(mnt)).encode()
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/cmdline", "rb") as handle:
                argv = handle.read().split(b"\0")
        except OSError:
            continue
        if needle in argv:
            pids.append(int(entry))
    return sorted(pids)


def state_files(state_dir):
    return sorted(
        glob.glob(os.path.join(glob.escape(str(state_dir)), STATE_FILE_PATTERN))
    )


def wait_no_state_files(state_dir, timeout=10):
    wait_until(
        lambda: not state_files(state_dir),
        timeout,
        description=f"state files to disappear from {state_dir}",
    )


def write_fuse_conf(path, *, mnt_path, state_dir, fs_path):
    Path(path).write_text(
        f"""[fuse]
mnt_path = "{mnt_path}"
state_dir = "{state_dir}"
fs_path = "{fs_path}"
web_port = 0
io_threads = 4
worker_threads = 4
list_limit = 1000
log = {{ level = "info", log_dir = "stdout", file_name = "fuse.log" }}
"""
    )


def detach_mount(mnt):
    libc = ctypes.CDLL(None, use_errno=True)
    libc.umount2(str(mnt).encode(), 2)
    for cmd in (
        ["fusermount3", "-u", "-z", str(mnt)],
        ["fusermount", "-u", "-z", str(mnt)],
        ["umount", "-l", str(mnt)],
    ):
        if not shutil.which(cmd[0]):
            continue
        try:
            subprocess.run(
                cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5
            )
        except Exception:
            pass
        if not is_mountpoint(mnt) and not mount_entries(mnt):
            break


class MountIOTimeout(AssertionError):
    pass


def _mount_worker_fd(handle):
    return handle if isinstance(handle, int) else handle.fileno()


def _ipc_set_timeout(conn, deadline):
    if deadline is None:
        conn.settimeout(None)
        return
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("mount IPC deadline expired")
    conn.settimeout(remaining)


def _ipc_send(conn, message, deadline=None):
    data = pickle.dumps(message, protocol=pickle.HIGHEST_PROTOCOL)
    if len(data) > MAX_IPC_FRAME:
        raise ValueError("mount IPC frame exceeds size limit")
    _ipc_set_timeout(conn, deadline)
    conn.sendall(struct.pack("!I", len(data)))
    _ipc_set_timeout(conn, deadline)
    conn.sendall(data)


def _ipc_recv_exact(conn, size, deadline):
    chunks = []
    while size:
        _ipc_set_timeout(conn, deadline)
        chunk = conn.recv(min(size, 65536))
        if not chunk:
            raise EOFError("mount IPC peer closed")
        chunks.append(chunk)
        size -= len(chunk)
    return b"".join(chunks)


def _ipc_recv(conn, deadline=None):
    size = struct.unpack("!I", _ipc_recv_exact(conn, 4, deadline))[0]
    if size > MAX_IPC_FRAME:
        raise ValueError("mount IPC frame exceeds size limit")
    message = pickle.loads(_ipc_recv_exact(conn, size, deadline))
    _ipc_set_timeout(conn, deadline)
    return message


def _mount_worker_main(conn, parent_conn, parent_pid):
    parent_conn.close()
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "could not arm mount worker parent-death signal")
    if os.getppid() != parent_pid:
        return
    try:
        _mount_worker_loop(conn)
    finally:
        conn.close()


def _mount_worker_loop(conn):
    handles = {}
    next_handle = 0
    while True:
        try:
            op, args = _ipc_recv(conn)
        except (EOFError, OSError):
            break
        if op == "close":
            for handle in handles.values():
                try:
                    if isinstance(handle, int):
                        os.close(handle)
                    else:
                        handle.close()
                except Exception:
                    pass
            handles.clear()
            try:
                _ipc_send(conn, (True, None))
            except OSError:
                pass
            break
        try:
            if op == "listdir":
                result = os.listdir(args["path"])
            elif op == "write_bytes":
                with open(args["path"], "wb") as handle:
                    handle.write(args["data"])
                result = None
            elif op == "mkdir":
                os.mkdir(args["path"])
                result = None
            elif op == "open_file":
                mode = args.get("mode", "rb")
                buffering = 0 if "b" in mode else -1
                handle = open(args["path"], mode, buffering=buffering)
                result = next_handle
                handles[next_handle] = handle
                next_handle += 1
            elif op == "open_dir":
                handle = os.open(args["path"], os.O_RDONLY | os.O_DIRECTORY)
                result = next_handle
                handles[next_handle] = handle
                next_handle += 1
            elif op == "read":
                handle = handles[args["handle"]]
                remaining = args["size"]
                chunks = []
                while remaining > 0:
                    chunk = handle.read(remaining)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    remaining -= len(chunk)
                result = b"".join(chunks)
            elif op == "flock":
                handle = handles[args["handle"]]
                flags = {
                    "lock_ex_nb": fcntl.LOCK_EX | fcntl.LOCK_NB,
                    "unlock": fcntl.LOCK_UN,
                }[args["operation"]]
                fcntl.flock(_mount_worker_fd(handle), flags)
                result = None
            elif op == "try_flock":
                fd = os.open(args["path"], os.O_RDONLY)
                try:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        result = True
                    except BlockingIOError:
                        result = False
                finally:
                    os.close(fd)
            elif op == "getdents":
                handle = handles[args["handle"]]
                result = getdents64(_mount_worker_fd(handle), args.get("size", 96))
            elif op == "close_handle":
                handle = handles.pop(args["handle"])
                if isinstance(handle, int):
                    os.close(handle)
                else:
                    handle.close()
                result = None
            elif op == "rmtree":
                shutil.rmtree(args["path"])
                result = None
            elif op == "exists":
                try:
                    os.lstat(args["path"])
                    result = True
                except OSError as exc:
                    if exc.errno != errno.ENOENT:
                        raise
                    result = False
            else:
                raise ValueError(f"unknown mount worker op: {op}")
            _ipc_send(conn, (True, result))
        except OSError as exc:
            try:
                _ipc_send(conn, (False, ("oserror", exc.errno, exc.strerror)))
            except OSError:
                break
        except Exception as exc:
            try:
                _ipc_send(conn, (False, ("error", repr(exc))))
            except OSError:
                break


class MountWorker:
    def __init__(self, label):
        self.label = label
        context = multiprocessing.get_context("fork")
        self._conn, child_conn = socket.socketpair()
        self._proc = context.Process(
            target=_mount_worker_main,
            args=(child_conn, self._conn, os.getpid()),
            name=f"{label}-mount-io",
            daemon=True,
        )
        self._proc.start()
        child_conn.close()

    def _terminate(self):
        proc = self._proc
        self._proc = None
        if proc is not None:
            try:
                if proc.is_alive():
                    proc.kill()
                proc.join(timeout=2)
                if proc.is_alive():
                    log(
                        f"WARN [{self.label}] mount I/O worker pid={proc.pid} has not exited"
                    )
            except OSError:
                pass
        try:
            self._conn.close()
        except Exception:
            pass

    def call(self, op, timeout=MOUNT_IO_TIMEOUT, **args):
        deadline = time.monotonic() + timeout
        proc = self._proc
        if proc is None or not proc.is_alive():
            raise AssertionError(f"[{self.label}] mount I/O worker is not running")
        try:
            _ipc_send(self._conn, (op, args), deadline)
            ok, payload = _ipc_recv(self._conn, deadline)
        except TimeoutError as exc:
            self._terminate()
            raise MountIOTimeout(
                f"[{self.label}] mount I/O {op} exceeded {timeout:.1f}s deadline"
            ) from exc
        except (EOFError, OSError, ValueError, pickle.UnpicklingError) as exc:
            self._terminate()
            raise AssertionError(
                f"[{self.label}] mount I/O worker transport failed: {exc}"
            ) from exc
        if not ok:
            if payload[0] == "oserror":
                raise OSError(payload[1], payload[2])
            raise AssertionError(f"[{self.label}] mount I/O {op} failed: {payload[1]}")
        return payload

    def listdir(self, path, timeout=MOUNT_IO_TIMEOUT):
        return self.call("listdir", timeout=timeout, path=path)

    def write_bytes(self, path, data, timeout=MOUNT_IO_TIMEOUT):
        return self.call("write_bytes", timeout=timeout, path=path, data=data)

    def mkdir(self, path, timeout=MOUNT_IO_TIMEOUT):
        return self.call("mkdir", timeout=timeout, path=path)

    def open_file(self, path, mode="rb", timeout=MOUNT_IO_TIMEOUT):
        return self.call("open_file", timeout=timeout, path=path, mode=mode)

    def open_dir(self, path, timeout=MOUNT_IO_TIMEOUT):
        return self.call("open_dir", timeout=timeout, path=path)

    def read(self, handle, size, timeout=MOUNT_IO_TIMEOUT):
        return self.call("read", timeout=timeout, handle=handle, size=size)

    def flock(self, handle, operation, timeout=MOUNT_IO_TIMEOUT):
        return self.call(
            "flock", timeout=timeout, handle=handle, operation=operation
        )

    def try_flock(self, path, timeout=MOUNT_IO_TIMEOUT):
        return self.call("try_flock", timeout=timeout, path=path)

    def getdents(self, handle, size=96, timeout=MOUNT_IO_TIMEOUT):
        return self.call("getdents", timeout=timeout, handle=handle, size=size)

    def close_handle(self, handle, timeout=MOUNT_IO_TIMEOUT):
        return self.call("close_handle", timeout=timeout, handle=handle)

    def rmtree(self, path, timeout=MOUNT_IO_TIMEOUT):
        return self.call("rmtree", timeout=timeout, path=path)

    def exists(self, path, timeout=MOUNT_IO_TIMEOUT):
        return self.call("exists", timeout=timeout, path=path)

    def close(self, timeout=3.0):
        proc = self._proc
        if proc is None:
            return
        try:
            if proc.is_alive():
                self.call("close", timeout=timeout)
        except Exception:
            pass
        finally:
            self._terminate()


def cleanup_backend_subtree(binary, scenario):
    cleanup_root = scenario.dir / "backend-cleanup"
    cleanup_mnt = cleanup_root / "mnt"
    cleanup_state = cleanup_root / "state"
    cleanup_mnt.mkdir(parents=True)
    cleanup_mnt = cleanup_mnt.resolve()
    cleanup_state.mkdir(mode=0o700)
    os.chmod(cleanup_state, 0o700)
    conf = cleanup_root / "curvine-cluster.toml"
    write_fuse_conf(
        conf,
        mnt_path=cleanup_mnt,
        state_dir=cleanup_state,
        fs_path=HANDOFF_BACKEND_ROOT,
    )
    args = [
        str(binary),
        "--conf",
        str(conf),
        "--mnt-path",
        str(cleanup_mnt),
        "--master-addrs",
        MASTER_ADDR,
        "--web-port",
        "0",
        "--io-threads",
        "2",
        "--worker-threads",
        "2",
    ]
    proc = subprocess.Popen(
        args,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    worker = MountWorker(f"{scenario.name}-backend-cleanup")
    try:
        deadline = time.monotonic() + 15
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError(
                    f"backend cleanup fuse exited early rc={proc.returncode}"
                )
            if is_mountpoint(cleanup_mnt):
                remaining = max(0.1, deadline - time.monotonic())
                try:
                    worker.listdir(
                        str(cleanup_mnt),
                        timeout=min(MOUNT_IO_TIMEOUT, remaining),
                    )
                    ready = True
                    break
                except OSError:
                    pass
            time.sleep(0.05)
        if not ready:
            raise AssertionError("backend cleanup mount did not become ready")
        leaf = scenario.backend_subtree_name
        if (
            not leaf.startswith(ROOT_PREFIX)
            or "/" in leaf
            or leaf in ("", ".", "..")
        ):
            raise AssertionError(f"refusing unsafe backend subtree cleanup: {leaf!r}")
        target = str(cleanup_mnt / leaf)
        if worker.exists(target):
            worker.rmtree(target)
        if worker.exists(target):
            raise AssertionError(
                f"backend subtree still exists after cleanup: {scenario.fs_path}"
            )
    finally:
        worker.close()
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.wait(timeout=2)
                except Exception:
                    pass
        for pid in process_pids_for_mount(cleanup_mnt):
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        detach_mount(cleanup_mnt)


class Scenario:
    def __init__(self, name, cleanup_binary):
        self.name = name
        self.dir = Path(tempfile.mkdtemp(prefix=f"{ROOT_PREFIX}{name}_")).resolve()
        self.mnt = self.dir / "mnt"
        self.state_dir = self.dir / "state"
        self.log_dir = self.dir / "run"
        self.backend_subtree_name = self.dir.name
        self.fs_path = f"{HANDOFF_BACKEND_ROOT}/{self.backend_subtree_name}"
        self.cleanup_binary = cleanup_binary
        self.backend_touched = False
        self.mnt.mkdir()
        self.state_dir.mkdir(mode=0o700)
        os.chmod(self.state_dir, 0o700)
        self.log_dir.mkdir()
        self.conf = self.dir / "curvine-cluster.toml"
        self.proc = None
        self._lines = []
        self._lock = threading.Lock()
        self._reader = None
        self.worker = MountWorker(name)
        self._write_conf(mnt=self.mnt, state_dir=self.state_dir)

    def _write_conf(self, mnt, state_dir):
        write_fuse_conf(
            self.conf,
            mnt_path=mnt,
            state_dir=state_dir,
            fs_path=self.fs_path,
        )

    def start(self, binary, env=None, preexec_fn=None, pass_fds=()):
        args = [
            str(binary),
            "--conf",
            str(self.conf),
            "--mnt-path",
            str(self.mnt),
            "--master-addrs",
            MASTER_ADDR,
            "--web-port",
            "0",
            "--io-threads",
            "4",
            "--worker-threads",
            "4",
        ]
        self.proc = subprocess.Popen(
            args,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=env,
            preexec_fn=preexec_fn,
            pass_fds=pass_fds,
        )
        self.backend_touched = True
        self._reader = threading.Thread(target=self._read_output, daemon=True)
        self._reader.start()
        return self.proc

    def _read_output(self):
        stream = self.proc.stdout
        if stream is None:
            return
        for raw in stream:
            line = raw.decode("utf-8", errors="replace")
            with self._lock:
                self._lines.append(line)

    def log_text(self):
        with self._lock:
            return "".join(self._lines)

    def log_tail(self, count=40):
        with self._lock:
            return "".join(self._lines[-count:])

    def log_mark(self):
        with self._lock:
            return len(self._lines)

    def log_since(self, mark):
        with self._lock:
            return "".join(self._lines[mark:])

    def wait_log(self, needle, mark=0, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if needle in self.log_since(mark):
                return
            if self.proc and self.proc.poll() is not None and mark == 0:
                break
            time.sleep(0.05)
        raise AssertionError(
            f"[{self.name}] log never contained {needle!r}\n--- log tail ---\n{self.log_tail()}"
        )

    def wait_mount_ready(self, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(
                    f"[{self.name}] fuse exited before mount ready (rc={self.proc.returncode})\n"
                    f"--- log tail ---\n{self.log_tail()}"
                )
            if is_mountpoint(self.mnt):
                remaining = max(0.1, deadline - time.monotonic())
                try:
                    self.worker.listdir(
                        str(self.mnt),
                        timeout=min(MOUNT_IO_TIMEOUT, remaining),
                    )
                    self.wait_log(
                        "fuse session started running",
                        timeout=min(5.0, max(0.1, deadline - time.monotonic())),
                    )
                    return
                except MountIOTimeout as exc:
                    raise AssertionError(
                        f"[{self.name}] mount stopped responding during readiness probe: {exc}\n"
                        f"--- log tail ---\n{self.log_tail()}"
                    ) from exc
                except OSError:
                    pass
            time.sleep(0.05)
        raise AssertionError(
            f"[{self.name}] mount never became ready\n--- log tail ---\n{self.log_tail()}"
        )

    def wait_mount_gone(self, timeout=10):
        wait_until(
            lambda: not is_mountpoint(self.mnt) and not mount_entries(self.mnt),
            timeout,
            description=f"[{self.name}] mount {self.mnt} to be unmounted",
        )

    def stop_all(self):
        active_error = sys.exc_info()[0]
        cleanup_errors = []
        cancellation = None

        def attempt(stage, cleanup):
            nonlocal cancellation
            try:
                cleanup()
            except SystemExit as exc:
                cancellation = exc
            except Exception as exc:
                cleanup_errors.append((stage, exc))

        def stop_process():
            if self.proc.poll() is None:
                try:
                    self.proc.kill()
                except ProcessLookupError:
                    pass

        def stop_mount_processes():
            nonlocal cancellation
            for pid in process_pids_for_mount(self.mnt):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                except SystemExit as exc:
                    cancellation = exc
                except Exception as exc:
                    cleanup_errors.append(("mount process shutdown", exc))
            wait_until(
                lambda: not process_pids_for_mount(self.mnt),
                5,
                description="processes to exit",
            )

        def remove_local_root():
            for mnt in (self.mnt, self.dir / "backend-cleanup" / "mnt"):
                if mount_entries(mnt):
                    raise AssertionError(
                        f"refusing to remove {self.dir}: mount {mnt} is still attached"
                    )
            shutil.rmtree(self.dir)

        if self.proc is not None:
            attempt("process shutdown", stop_process)
            attempt("process wait", lambda: self.proc.wait(timeout=5))
        attempt("mount process shutdown", stop_mount_processes)
        attempt("unmount", lambda: detach_mount(self.mnt))
        attempt("worker close", self.worker.close)
        if self._reader is not None:
            attempt("log reader", lambda: self._reader.join(timeout=1))
        if self.backend_touched:
            attempt(
                "backend cleanup",
                lambda: cleanup_backend_subtree(self.cleanup_binary, self),
            )
        attempt("local cleanup", remove_local_root)
        if cleanup_errors:
            detail = "; ".join(
                f"{stage}: {type(exc).__name__}: {exc}" for stage, exc in cleanup_errors
            )
            message = f"[{self.name}] cleanup failed: {detail}"
            log(f"WARN {message}")
        if cancellation is not None:
            raise cancellation
        if cleanup_errors and active_error is None:
            raise AssertionError(message) from cleanup_errors[0][1]


def wait_single_process(scenario, excluded=(), timeout=15):
    def only_one():
        pids = [p for p in process_pids_for_mount(scenario.mnt) if p not in excluded]
        if len(pids) > 1:
            raise AssertionError(
                f"[{scenario.name}] more than one fuse process for mount: {pids}"
            )
        return pids[0] if pids else None

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pid = only_one()
        if pid is not None:
            return pid
        time.sleep(0.05)
    raise AssertionError(
        f"[{scenario.name}] no fuse process found for {scenario.mnt}\n"
        f"--- log tail ---\n{scenario.log_tail()}"
    )


def test_replace_binary_success(binary):
    scenario = Scenario("thr01_09_replace_success", binary)
    worker = scenario.worker
    try:
        work_bin = scenario.dir / "curvine-fuse"
        copy_binary(binary, work_bin)
        old_inode = os.stat(work_bin).st_ino

        proc = scenario.start(work_bin)
        scenario.wait_mount_ready()
        assert_true(len(mount_entries(scenario.mnt)) == 1, "expected one FUSE mount entry")
        assert_true(
            process_pids_for_mount(scenario.mnt) == [proc.pid],
            "expected exactly the launched fuse pid",
        )

        file1_path = scenario.mnt / "handoff_file1.txt"
        data = generate_data(KB_SIZE)
        worker.write_bytes(str(file1_path), data)
        file1_handle = worker.open_file(str(file1_path), "rb")
        first = worker.read(file1_handle, 100)
        assert_true(first == data[:100], "pre-reload file1 read mismatch")

        file3_path = scenario.mnt / "handoff_file3.txt"
        worker.write_bytes(str(file3_path), data)
        file3_handle = worker.open_file(str(file3_path), "rb")
        worker.flock(file3_handle, "lock_ex_nb")
        assert_true(
            not worker.try_flock(str(file3_path)),
            "contender acquired flock while holder held it before reload",
        )

        # Let the write/close responses settle before triggering shutdown.
        time.sleep(0.3)

        staged = scenario.dir / "curvine-fuse.new"
        copy_binary(binary, staged)
        new_inode = os.stat(staged).st_ino
        assert_true(new_inode != old_inode, "replacement binary must have a new inode")
        os.replace(staged, work_bin)

        old_exe = os.readlink(f"/proc/{proc.pid}/exe")
        assert_true(
            old_exe.endswith(" (deleted)"),
            f"old process should run a deleted executable, got {old_exe}",
        )

        mark = scenario.log_mark()
        os.kill(proc.pid, signal.SIGUSR1)
        returncode = proc.wait(timeout=15)
        assert_true(
            returncode == 0,
            f"old process failed successful reload on replaced binary: rc={returncode}\n"
            f"{scenario.log_since(mark)}",
        )

        successor = wait_single_process(scenario, excluded=(proc.pid,))
        scenario.wait_log("fuse session started running", mark=mark, timeout=20)
        wait_no_state_files(scenario.state_dir, timeout=10)
        assert_true(len(mount_entries(scenario.mnt)) == 1, "expected one FUSE mount after reload")
        assert_true(
            process_pids_for_mount(scenario.mnt) == [successor],
            "expected exactly one successor fuse process",
        )

        succ_exe = os.readlink(f"/proc/{successor}/exe")
        assert_true(
            succ_exe.endswith(" (deleted)") is False,
            f"successor executable should be the replacement: {succ_exe}",
        )
        assert_true(
            os.path.realpath(succ_exe) == os.path.realpath(work_bin),
            f"successor ran {succ_exe}, expected replacement {work_bin}",
        )
        assert_true(
            os.stat(succ_exe).st_ino == new_inode,
            "successor executable inode does not match replacement binary",
        )

        logs = scenario.log_since(mark)
        forwarded = re.findall(r"forwarding reload client name (\S+) to the successor", logs)
        adopted = re.findall(r"adopting reload client name (\S+)", logs)
        assert_true(forwarded, "old process did not log the forwarded client name")
        assert_true(adopted, "successor did not log the adopted client name")
        assert_true(
            adopted[-1] == forwarded[-1],
            f"client name changed across reload: {forwarded[-1]} -> {adopted[-1]}",
        )

        rest = worker.read(file1_handle, KB_SIZE - 100)
        assert_true(rest == data[100:], "open file descriptor data mismatch after reload")
        assert_true(
            not worker.try_flock(str(file3_path)),
            "contender acquired flock while holder still held it after reload",
        )
        worker.flock(file3_handle, "unlock")
        assert_true(
            worker.try_flock(str(file3_path)),
            "contender stayed blocked after holder unlocked post-reload lock",
        )
        worker.flock(file3_handle, "lock_ex_nb")
        worker.flock(file3_handle, "unlock")
        wait_no_state_files(scenario.state_dir, timeout=5)

        log(
            f"PASS T-HR-01/T-HR-09: replacement binary {work_bin} executed as pid {successor}, "
            f"single mount, open fd/flock/client-name preserved, state file removed"
        )
    finally:
        scenario.stop_all()


def test_failed_handoff_unmount(binary, name, mutate):
    scenario = Scenario(name, binary)
    try:
        work_bin = scenario.dir / "curvine-fuse"
        copy_binary(binary, work_bin)
        proc = scenario.start(work_bin)
        scenario.wait_mount_ready()
        assert_true(len(mount_entries(scenario.mnt)) == 1, "expected one pre-failure mount entry")

        mutate(work_bin)
        old_exe = os.readlink(f"/proc/{proc.pid}/exe")
        assert_true(
            old_exe.endswith(" (deleted)"),
            f"old process should reference a deleted executable, got {old_exe}",
        )
        time.sleep(0.2)

        mark = scenario.log_mark()
        os.kill(proc.pid, signal.SIGUSR1)
        returncode = proc.wait(timeout=15)
        assert_true(returncode != 0, f"failed handoff must exit nonzero, got rc=0")

        scenario.wait_mount_gone(timeout=10)
        wait_until(
            lambda: not process_pids_for_mount(scenario.mnt),
            5,
            description="no surviving fuse process",
        )
        wait_no_state_files(scenario.state_dir, timeout=5)
        logs = scenario.log_since(mark)
        assert_true(
            "reload: new process spawned successfully" not in logs,
            f"failed handoff unexpectedly spawned a successor:\n{logs}",
        )
        log(
            f"PASS {name}: old process exited rc={returncode}, mount unmounted, "
            f"no successor, no state file left"
        )
    finally:
        scenario.stop_all()


def mutate_deleted(binary_path):
    os.unlink(binary_path)
    assert_true(not os.path.exists(binary_path), "deleted executable path still exists")


def mutate_non_executable_replacement(binary_path):
    staged = binary_path.parent / "curvine-fuse.nonexec"
    staged.write_bytes(b"#!/bin/sh\nexit 1\n")
    os.chmod(staged, 0o644)
    os.replace(staged, binary_path)
    assert_true(os.path.exists(binary_path), "replacement path should exist")
    assert_true(
        not os.access(binary_path, os.X_OK),
        "replacement path must not be executable",
    )


def test_persist_failure_unmount(binary):
    scenario = Scenario("thr04_persist_failure", binary)

    def limit_state_file_write():
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE, (1, 1))

    try:
        proc = scenario.start(binary, preexec_fn=limit_state_file_write)
        scenario.wait_mount_ready()
        time.sleep(0.3)
        assert_true(not state_files(scenario.state_dir), "state_dir should start empty")

        mark = scenario.log_mark()
        os.kill(proc.pid, signal.SIGUSR1)
        returncode = proc.wait(timeout=15)
        assert_true(returncode != 0, "persist failure must exit nonzero")

        scenario.wait_mount_gone(timeout=10)
        wait_until(
            lambda: not process_pids_for_mount(scenario.mnt),
            5,
            description="no surviving fuse process",
        )
        wait_no_state_files(scenario.state_dir, timeout=5)
        logs = scenario.log_since(mark)
        assert_true(
            "reload: new process spawned successfully" not in logs,
            f"persist failure unexpectedly spawned a successor:\n{logs}",
        )
        log(
            f"PASS T-HR-04: late persist failure exited rc={returncode}, mount unmounted, "
            f"state file removed, no successor"
        )
    finally:
        scenario.stop_all()


def test_sigterm_during_reload_request(binary):
    scenario = Scenario("thr06_queued_sigterm", binary)
    try:
        proc = scenario.start(binary)
        scenario.wait_mount_ready()
        time.sleep(0.3)
        mark = scenario.log_mark()

        os.kill(proc.pid, signal.SIGSTOP)
        wait_until(
            lambda: Path(f"/proc/{proc.pid}/stat").read_text().split()[2] == "T",
            5,
            description="fuse process to stop",
        )
        os.kill(proc.pid, signal.SIGUSR1)
        os.kill(proc.pid, signal.SIGTERM)
        time.sleep(0.1)
        os.kill(proc.pid, signal.SIGCONT)

        returncode = proc.wait(timeout=15)
        assert_true(returncode == 0, f"termination during reload request must exit 0: {returncode}")
        scenario.wait_mount_gone(timeout=10)
        wait_until(
            lambda: not process_pids_for_mount(scenario.mnt),
            5,
            description="no successor after termination",
        )
        wait_no_state_files(scenario.state_dir, timeout=5)
        logs = scenario.log_since(mark)
        assert_true(
            "received termination signal" in logs,
            f"termination intent was not processed:\n{logs}",
        )
        assert_true(
            "persist: task started" not in logs,
            f"termination should win over SIGUSR1 persist:\n{logs}",
        )
        assert_true(
            "reload: new process spawned successfully" not in logs,
            f"termination must not spawn a successor:\n{logs}",
        )
        log(
            "PASS T-HR-06: queued SIGTERM outranks SIGUSR1 reload, mount unmounted, "
            "no orphan successor, no state file"
        )
    finally:
        scenario.stop_all()


SYS_GETDENTS64 = {
    "x86_64": 217,
    "aarch64": 61,
}


def getdents64(fd, size=96):
    arch = os.uname().machine
    number = SYS_GETDENTS64.get(arch)
    if number is None:
        raise RuntimeError(f"unsupported architecture for getdents64: {arch}")
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    buf = ctypes.create_string_buffer(size)
    count = libc.syscall(
        ctypes.c_long(number),
        ctypes.c_int(fd),
        ctypes.cast(buf, ctypes.c_void_p),
        ctypes.c_size_t(size),
    )
    if count < 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))
    if count == 0:
        return []

    data = buf.raw[:count]
    entries = []
    pos = 0
    while pos < count:
        _, _, reclen, _ = struct.unpack_from("<QqHB", data, pos)
        if reclen == 0:
            break
        name = data[pos + 19 : pos + reclen].split(b"\0", 1)[0].decode()
        entries.append(name)
        pos += reclen
    return entries


def test_dir_handle_resume(binary):
    scenario = Scenario("thr07_dir_handle", binary)
    worker = scenario.worker
    dir_handle = None
    try:
        proc = scenario.start(binary)
        scenario.wait_mount_ready()

        target_dir = scenario.mnt / f"handoff_dir_{scenario.dir.name}"
        worker.mkdir(str(target_dir))
        originals = [f"f{i:02d}" for i in range(1, 7)]
        for name in originals:
            worker.write_bytes(str(target_dir / name), b"x")
        time.sleep(0.3)

        dir_handle = worker.open_dir(str(target_dir))
        pre = []
        while len(pre) < 3:
            batch = worker.getdents(dir_handle, 96)
            if not batch:
                break
            pre.extend(batch)
        expected_base = {".", "..", *originals}
        assert_true(
            0 < len(pre) < len(expected_base),
            f"expected a partial directory read before reload, got {pre}",
        )

        added = ["0_new_a", "0_new_b"]
        for name in added:
            worker.write_bytes(str(target_dir / name), b"y")
        time.sleep(0.3)

        mark = scenario.log_mark()
        os.kill(proc.pid, signal.SIGUSR1)
        returncode = proc.wait(timeout=15)
        assert_true(
            returncode == 0,
            f"reload failed during directory handle test: rc={returncode}\n"
            f"{scenario.log_since(mark)}",
        )
        wait_single_process(scenario, excluded=(proc.pid,))
        scenario.wait_log("fuse session started running", mark=mark, timeout=20)
        wait_no_state_files(scenario.state_dir, timeout=10)
        assert_true(is_mountpoint(scenario.mnt), "mount disappeared across reload")

        post = []
        while True:
            batch = worker.getdents(dir_handle, 96)
            if not batch:
                break
            post.extend(batch)

        combined = pre + post
        duplicates = sorted({name for name in combined if combined.count(name) > 1})
        assert_true(not duplicates, f"duplicate directory entries after reload: {duplicates}")
        missing = sorted((expected_base | set(added)) - set(combined))
        assert_true(not missing, f"directory entries skipped after reload: {missing}")
        log(
            "PASS T-HR-07: resumed open directory fd after reload with changed directory: "
            f"no duplicates/skips ({combined})"
        )
    finally:
        if dir_handle is not None:
            try:
                worker.close_handle(dir_handle)
            except Exception:
                pass
        scenario.stop_all()


def test_unsupported_state_version_retained(binary):
    scenario = Scenario("thr08_state_version", binary)
    fake_fd = None
    state_path = scenario.state_dir / "unsupported_version.data"
    try:
        fake_file = scenario.dir / "inherited_fd"
        fake_file.write_bytes(b"x")
        fake_fd = os.open(str(fake_file), os.O_RDWR)
        os.set_inheritable(fake_fd, True)
        fake_mnt = scenario.dir / "restored_fake_mnt"

        payload = (
            json.dumps({str(fake_fd): str(fake_mnt)}).encode()
            + b"\n"
            + b"cvfs"
            + b"2\n"
        )
        state_path.write_bytes(payload)
        os.chmod(state_path, 0o600)

        env = os.environ.copy()
        env["CURVINE_FUSE_STATE_PATH"] = str(state_path)
        args = [
            str(binary),
            "--conf",
            str(scenario.conf),
            "--mnt-path",
            str(scenario.mnt),
            "--master-addrs",
            MASTER_ADDR,
            "--web-port",
            "0",
            "--io-threads",
            "4",
            "--worker-threads",
            "4",
        ]
        scenario.backend_touched = True
        result = subprocess.run(
            args,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
            pass_fds=(fake_fd,),
            timeout=30,
        )
        output = result.stdout
        assert_true(result.returncode != 0, "unsupported state version must fail closed")
        assert_true(
            "unsupported version" in output,
            f"failure did not report unsupported version:\n{output[-3000:]}",
        )
        assert_true(
            state_path.exists() and state_path.read_bytes() == payload,
            "failed restore must retain the state file unchanged",
        )
        assert_true(
            not is_mountpoint(scenario.mnt),
            "failed state restore must not mount the target path",
        )
        log(
            f"PASS T-HR-08: unsupported state version rejected fail-closed, "
            f"state file retained at {state_path}"
        )
    finally:
        if fake_fd is not None:
            try:
                os.close(fake_fd)
            except OSError:
                pass
        scenario.stop_all()


def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="Real-mount curvine-fuse hot-reload handoff assertions"
    )
    parser.add_argument("--suite", default="fuse:reload")
    parser.add_argument(
        "--binary",
        "--fuse-binary",
        dest="binary",
        default=None,
        help="curvine-fuse binary path (default: CURVINE_FUSE_BIN or repo build)",
    )
    parser.add_argument(
        "--master-addrs",
        default=None,
        help="comma-separated master endpoints, e.g. 127.0.0.1:8995",
    )
    parser.add_argument(
        "--master-conf",
        "--conf",
        dest="master_conf",
        default=None,
        help="curvine-cluster.toml to read [client] master_addrs from",
    )
    parser.add_argument(
        "--json",
        "--json-output",
        dest="json_output",
        default=None,
        help="write a cvtest-compatible JSON result payload to this path",
    )
    parser.add_argument(
        "--log",
        default="",
        help="log path recorded in the result payload (stdout is left untouched)",
    )
    return parser


def main(argv=None):
    args = build_arg_parser().parse_args(argv)
    started = time.monotonic()
    results = []
    binary = None
    master_addrs = None

    def emit(return_code, error=None, finished=True):
        payload = build_payload(
            suite=args.suite,
            results=results,
            binary=binary,
            master_addrs=master_addrs,
            duration_ms=(time.monotonic() - started) * 1000.0,
            return_code=return_code,
            log_file=args.log,
            error=error,
            finished=finished,
        )
        if args.json_output:
            write_json_atomic(args.json_output, payload)
        return payload

    try:
        ensure_mount_namespace()
        binary = resolve_binary(args.binary)
        master_addrs = resolve_master_addrs(args)
        global MASTER_ADDR
        MASTER_ADDR = master_addrs
    except Exception as exc:
        traceback.print_exc()
        emit(1, error=str(exc), finished=False)
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 1

    log(f"curvine-fuse binary: {binary}")
    log(f"master endpoint: {MASTER_ADDR}")

    cases = [
        ("T-HR-01-09", lambda: test_replace_binary_success(binary)),
        (
            "T-HR-02",
            lambda: test_failed_handoff_unmount(
                binary, "thr02_deleted_binary", mutate_deleted
            ),
        ),
        (
            "T-HR-03",
            lambda: test_failed_handoff_unmount(
                binary, "thr03_nonexec_replacement", mutate_non_executable_replacement
            ),
        ),
        ("T-HR-04", lambda: test_persist_failure_unmount(binary)),
        ("T-HR-06", lambda: test_sigterm_during_reload_request(binary)),
        ("T-HR-07", lambda: test_dir_handle_resume(binary)),
        ("T-HR-08", lambda: test_unsupported_state_version_retained(binary)),
    ]

    all_passed = True
    for name, run_case in cases:
        try:
            run_case()
            results.append({"name": name, "status": "PASSED"})
        except Exception as exc:
            all_passed = False
            traceback.print_exc()
            print(f"FAIL {name}: {exc}", file=sys.stderr, flush=True)
            results.append({"name": name, "status": "FAILED"})
        complete = len(results) == len(cases)
        emit(
            0 if complete and all_passed else 1,
            finished=complete,
        )

    if all_passed:
        log("All real-mount handoff assertions passed")
        return 0
    log(
        f"Real-mount handoff assertions failed: "
        f"{sum(1 for item in results if item['status'] == 'FAILED')}/{len(results)}"
    )
    return 1


def _handle_sigterm(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _handle_sigterm)
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
