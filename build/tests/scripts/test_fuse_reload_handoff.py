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

import ctypes
import errno
import io
import multiprocessing
import os
import pickle
import select
import shutil
import signal
import socket
import struct
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import fuse_reload_handoff_test as handoff


def stalled_response(conn, mode):
    handoff._ipc_recv(conn)
    payload = pickle.dumps((True, ["entry"] * 5000))
    header = struct.pack("!I", len(payload))
    if mode == "header":
        conn.sendall(header[:2])
    elif mode == "body":
        conn.sendall(header + payload[:100])
    elif mode == "drip":
        for byte in header + payload:
            conn.sendall(bytes([byte]))
            threading.Event().wait(0.08)
    else:
        conn.sendall(header)
    threading.Event().wait(30)


def stalled_request(conn):
    conn.sendall(b"ready")
    threading.Event().wait(30)


def worker_parent(conn, root, blocked):
    signal.signal(signal.SIGTERM, handoff._handle_sigterm)
    worker = handoff.MountWorker("parent-death")
    try:
        worker.listdir(root)
        conn.send(worker._proc.pid)
        if blocked:
            worker.open_file(str(Path(root) / "fifo"), timeout=30)
        else:
            signal.pause()
    finally:
        worker.close(timeout=0.1)
        conn.close()


class MountProbeTests(unittest.TestCase):
    def test_mountinfo_decodes_paths_without_querying_mount_attributes(self):
        target = "/tmp/handoff space\tline\nslash\\mnt"
        escaped = r"/tmp/handoff\040space\011line\012slash\134mnt"
        line = f"1 0 0:1 / {escaped} rw - fuse.curvinefs curvine rw\n"
        with patch("builtins.open", return_value=io.StringIO(line)), patch(
            "os.lstat", side_effect=AssertionError("mount attributes queried")
        ), patch("os.path.ismount", side_effect=AssertionError("ismount fallback")):
            self.assertTrue(handoff.is_mountpoint(target))
        with patch("builtins.open", return_value=io.StringIO(line)):
            self.assertEqual(handoff.mount_entries(target), [line.strip()])

    def test_mountinfo_errors_propagate(self):
        with patch("builtins.open", side_effect=OSError(errno.EIO, "mountinfo error")):
            with self.assertRaises(OSError) as caught:
                handoff.is_mountpoint("/tmp/handoff")
        self.assertEqual(caught.exception.errno, errno.EIO)

    def test_process_probe_does_not_query_mount_attributes(self):
        with patch("os.listdir", return_value=["123"]), patch(
            "builtins.open", return_value=io.BytesIO(b"fuse\0/tmp/mnt\0")
        ), patch("os.lstat", side_effect=AssertionError("mount attributes queried")):
            self.assertEqual(handoff.process_pids_for_mount("/tmp/mnt"), [123])

    def test_readiness_deadline_uses_only_mountinfo_and_worker(self):
        scenario = handoff.Scenario("probe", "/unused")
        scenario.proc = SimpleNamespace(poll=lambda: None)
        try:
            with patch.object(handoff, "mount_entries", return_value=["mounted"]), patch(
                "os.lstat", side_effect=AssertionError("parent queried mount attributes")
            ), patch.object(
                scenario.worker, "listdir", side_effect=handoff.MountIOTimeout("blocked")
            ):
                with self.assertRaisesRegex(AssertionError, "stopped responding"):
                    scenario.wait_mount_ready(timeout=0.1)
        finally:
            scenario.worker.close()
            shutil.rmtree(scenario.dir)

    def test_unmount_probe_does_not_query_mount_attributes(self):
        scenario = SimpleNamespace(name="gone", mnt=Path("/tmp/mnt"))
        with patch("builtins.open", side_effect=lambda *args: io.StringIO("")), patch(
            "os.lstat", side_effect=AssertionError("mount attributes queried")
        ), patch("os.stat", side_effect=AssertionError("mount attributes queried")):
            handoff.Scenario.wait_mount_gone(scenario, timeout=0.1)


class WorkerTests(unittest.TestCase):
    def test_normal_io_and_missing_path(self):
        with tempfile.TemporaryDirectory() as root:
            worker = handoff.MountWorker("normal")
            try:
                path = str(Path(root) / "data")
                self.assertFalse(worker.exists(path))
                worker.write_bytes(path, b"abcdef")
                self.assertTrue(worker.exists(path))
                handle = worker.open_file(path)
                self.assertEqual(worker.read(handle, 2), b"ab")
                self.assertEqual(worker.read(handle, 4), b"cdef")
                worker.close_handle(handle)
            finally:
                worker.close()

    def test_only_enoent_is_absent(self):
        for error in [errno.ENOENT, errno.EIO, errno.ENOTCONN, errno.EACCES]:
            with self.subTest(error=error):
                with patch("os.lstat", side_effect=OSError(error, "injected stat error")):
                    worker = handoff.MountWorker("stat-error")
                try:
                    if error == errno.ENOENT:
                        self.assertFalse(worker.exists("/owned-leaf"))
                    else:
                        with self.assertRaises(OSError) as caught:
                            worker.exists("/owned-leaf")
                        self.assertEqual(caught.exception.errno, error)
                finally:
                    worker.close()

    def test_closing_parent_endpoint_exits_idle_worker(self):
        worker = handoff.MountWorker("eof")
        proc = worker._proc
        try:
            worker._conn.close()
            proc.join(timeout=1)
            self.assertFalse(proc.is_alive(), "idle worker did not observe EOF")
            self.assertEqual(proc.exitcode, 0)
        finally:
            worker._terminate()

    def test_wrong_parent_pid_exits_before_receiving(self):
        context = multiprocessing.get_context("fork")
        parent, child = socket.socketpair()
        proc = context.Process(
            target=handoff._mount_worker_main,
            args=(child, parent, os.getpid() + 1),
        )
        proc.start()
        child.close()
        try:
            proc.join(timeout=1)
            self.assertFalse(proc.is_alive())
            self.assertEqual(proc.exitcode, 0)
        finally:
            if proc.is_alive():
                proc.kill()
            proc.join(timeout=1)
            parent.close()

    def test_fifo_open_times_out_and_reaps_worker(self):
        with tempfile.TemporaryDirectory() as root:
            fifo = str(Path(root) / "fifo")
            os.mkfifo(fifo)
            worker = handoff.MountWorker("fifo")
            proc = worker._proc
            started = time.monotonic()
            try:
                with self.assertRaises(handoff.MountIOTimeout):
                    worker.open_file(fifo, timeout=0.15)
                self.assertLess(time.monotonic() - started, 1)
                self.assertFalse(proc.is_alive())
            finally:
                worker.close()

    def test_full_response_deadline_includes_partial_frames_and_drip(self):
        for mode in ["header", "length", "body", "drip"]:
            with self.subTest(mode=mode):
                with patch.object(
                    handoff, "_mount_worker_loop",
                    side_effect=lambda conn: stalled_response(conn, mode),
                ):
                    worker = handoff.MountWorker("partial-frame")
                proc = worker._proc
                started = time.monotonic()
                try:
                    with self.assertRaises(handoff.MountIOTimeout):
                        worker.listdir("/unused", timeout=0.15)
                    self.assertLess(time.monotonic() - started, 1)
                    self.assertFalse(proc.is_alive())
                finally:
                    worker.close()

    def test_request_send_has_deadline(self):
        for blocked_header in [False, True]:
            with self.subTest(blocked_header=blocked_header):
                with patch.object(
                    handoff, "_mount_worker_loop", side_effect=stalled_request
                ):
                    worker = handoff.MountWorker("blocked-send")
                proc = worker._proc
                try:
                    worker._conn.settimeout(1)
                    self.assertEqual(worker._conn.recv(5), b"ready")
                    worker._conn.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
                    if blocked_header:
                        worker._conn.setblocking(False)
                        while True:
                            try:
                                worker._conn.send(b"x" * 4096)
                            except BlockingIOError:
                                break
                    started = time.monotonic()
                    with self.assertRaises(handoff.MountIOTimeout):
                        worker.write_bytes(
                            "/unused", b"x" * (2 * 1024 * 1024), timeout=0.15
                        )
                    self.assertLess(time.monotonic() - started, 1)
                    self.assertFalse(proc.is_alive())
                finally:
                    worker.close()

    def test_partial_response_eof_terminates_worker(self):
        def partial_then_close(conn):
            handoff._ipc_recv(conn)
            conn.sendall(struct.pack("!I", 100) + b"partial")

        with patch.object(handoff, "_mount_worker_loop", side_effect=partial_then_close):
            worker = handoff.MountWorker("partial-eof")
        proc = worker._proc
        try:
            with self.assertRaisesRegex(AssertionError, "transport failed"):
                worker.listdir("/unused", timeout=1)
            self.assertFalse(proc.is_alive())
        finally:
            worker.close()

    def test_close_has_full_transfer_deadline(self):
        with patch.object(
            handoff, "_mount_worker_loop",
            side_effect=lambda conn: stalled_response(conn, "body"),
        ):
            worker = handoff.MountWorker("blocked-close")
        proc = worker._proc
        started = time.monotonic()
        worker.close(timeout=0.15)
        self.assertLess(time.monotonic() - started, 1)
        self.assertFalse(proc.is_alive())

    def test_oversized_frame_is_rejected_before_body_read(self):
        parent, child = socket.socketpair()
        try:
            child.sendall(struct.pack("!I", handoff.MAX_IPC_FRAME + 1))
            with self.assertRaisesRegex(ValueError, "size limit"):
                handoff._ipc_recv(parent, time.monotonic() + 0.1)
        finally:
            parent.close()
            child.close()

    def test_parent_death_stops_idle_and_blocked_workers(self):
        libc = ctypes.CDLL(None, use_errno=True)
        previous = ctypes.c_int()
        self.assertEqual(libc.prctl(37, ctypes.byref(previous), 0, 0, 0), 0)
        self.assertEqual(libc.prctl(36, 1, 0, 0, 0), 0)
        try:
            for blocked in [False, True]:
                for sig in [signal.SIGTERM, signal.SIGKILL]:
                    with self.subTest(
                        blocked=blocked, signal=sig
                    ), tempfile.TemporaryDirectory() as root:
                        os.mkfifo(str(Path(root) / "fifo"))
                        context = multiprocessing.get_context("fork")
                        parent_conn, child_conn = context.Pipe()
                        parent_proc = context.Process(
                            target=worker_parent, args=(child_conn, root, blocked)
                        )
                        parent_proc.start()
                        child_conn.close()
                        worker_pid = None
                        worker_fd = None
                        try:
                            self.assertTrue(
                                parent_conn.poll(2), "worker startup did not finish"
                            )
                            worker_pid = parent_conn.recv()
                            worker_fd = os.pidfd_open(worker_pid)
                            if blocked:
                                handoff.wait_until(
                                    lambda: Path(f"/proc/{worker_pid}/wchan").read_text()
                                    .strip() == "wait_for_partner",
                                    timeout=2,
                                    interval=0.01,
                                    description="worker to block in FIFO open",
                                )
                            os.kill(parent_proc.pid, sig)
                            parent_proc.join(timeout=2)
                            self.assertFalse(parent_proc.is_alive())
                            self.assertTrue(
                                select.select([worker_fd], [], [], 2)[0],
                                "orphan worker survived parent death",
                            )
                            try:
                                os.waitpid(worker_pid, 0)
                            except ChildProcessError:
                                pass
                        finally:
                            if parent_proc.is_alive():
                                parent_proc.kill()
                                parent_proc.join(timeout=1)
                            if worker_fd is not None:
                                if not select.select([worker_fd], [], [], 0)[0]:
                                    os.kill(worker_pid, signal.SIGKILL)
                                os.close(worker_fd)
                                try:
                                    os.waitpid(worker_pid, 0)
                                except ChildProcessError:
                                    pass
                            parent_conn.close()
        finally:
            self.assertEqual(libc.prctl(36, previous.value, 0, 0, 0), 0)


class CleanupTests(unittest.TestCase):
    def run_cleanup(self, root, error=None, after_delete=False):
        leaf = f"{handoff.ROOT_PREFIX}owned"
        scenario = SimpleNamespace(
            dir=Path(root), name="cleanup", backend_subtree_name=leaf,
            fs_path=f"{handoff.HANDOFF_BACKEND_ROOT}/{leaf}",
        )
        mount = Path(root) / "backend-cleanup" / "mnt"
        target = mount / leaf
        sibling = mount / f"{handoff.ROOT_PREFIX}sibling"
        real_lstat = os.lstat

        def lstat(path, *args, **kwargs):
            if os.fspath(path) == str(target) and error is not None:
                if not after_delete or not os.path.exists(target):
                    raise OSError(error, "injected cleanup stat error")
            return real_lstat(path, *args, **kwargs)

        def start_daemon(*args, **kwargs):
            target.mkdir()
            (target / "marker").write_text("owned")
            sibling.mkdir()
            (sibling / "marker").write_text("sentinel")
            proc = SimpleNamespace(returncode=None)
            proc.poll = lambda: proc.returncode
            proc.terminate = lambda: setattr(proc, "returncode", 0)
            proc.kill = proc.terminate
            proc.wait = lambda **kwargs: 0
            return proc

        with patch.object(
            handoff.subprocess, "Popen", side_effect=start_daemon
        ), patch.object(handoff, "is_mountpoint", return_value=True), patch.object(
            handoff, "process_pids_for_mount", return_value=[]
        ), patch.object(handoff, "detach_mount"), patch("os.lstat", side_effect=lstat):
            if error is None:
                handoff.cleanup_backend_subtree("/unused", scenario)
            else:
                with self.assertRaises(OSError) as caught:
                    handoff.cleanup_backend_subtree("/unused", scenario)
                self.assertEqual(caught.exception.errno, error)
        self.assertEqual((sibling / "marker").read_text(), "sentinel")
        if not after_delete and error is not None:
            self.assertEqual((target / "marker").read_text(), "owned")
        else:
            self.assertFalse(target.exists())

    def test_cleanup_deletes_only_owned_leaf(self):
        with tempfile.TemporaryDirectory() as root:
            self.run_cleanup(root)

    def test_cleanup_stat_errors_never_report_success(self):
        for error in [errno.EIO, errno.ENOTCONN, errno.EACCES]:
            for after_delete in [False, True]:
                with self.subTest(
                    error=error, after_delete=after_delete
                ), tempfile.TemporaryDirectory() as root:
                    self.run_cleanup(root, error, after_delete)


if __name__ == "__main__":
    unittest.main()
