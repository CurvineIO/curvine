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
from unittest.mock import Mock, patch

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


class ScenarioCleanupTests(unittest.TestCase):
    def setUp(self):
        self.scenario = handoff.Scenario("stop-all", "/unused")
        self.root = self.scenario.dir
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.worker_proc = self.scenario.worker._proc
        self.real_close = self.scenario.worker.close
        self.addCleanup(self.reap_worker)
        # Complete child prctl setup before mocking CDLL in the parent.
        self.scenario.worker.listdir(str(self.root), timeout=2)
        self.output = io.StringIO()
        self.start_patch("sys.stdout", self.output)
        self.start_patch("sys.stderr", self.output)
        self.start_patch("ctypes.CDLL")
        self.start_patch("fuse_reload_handoff_test.shutil.which", return_value="/mock/tool")
        self.start_patch("fuse_reload_handoff_test.subprocess.run")
        self.start_patch(
            "fuse_reload_handoff_test.subprocess.Popen",
            side_effect=AssertionError("unexpected daemon launch"),
        )
        self.start_patch("fuse_reload_handoff_test.process_pids_for_mount", return_value=[])
        self.backend = self.start_patch("fuse_reload_handoff_test.cleanup_backend_subtree")
        self.rmtree = self.start_patch("shutil.rmtree", wraps=shutil.rmtree)
        self.scenario.backend_touched = True
        self.daemon = Mock()
        self.daemon.poll.return_value = None
        self.scenario.proc = self.daemon
        self.reader = Mock()
        self.scenario._reader = self.reader
        self.mountinfo_text = ""
        self.mountinfo_error = None
        self.mountinfo_remaining = 0
        self.real_open = open
        self.start_patch("builtins.open", side_effect=self.open_mountinfo)

    def start_patch(self, *args, **kwargs):
        mock_patch = patch(*args, **kwargs)
        result = mock_patch.start()
        self.addCleanup(mock_patch.stop)
        return result

    def reap_worker(self):
        self.real_close(timeout=0.2)
        if self.worker_proc.is_alive():
            self.worker_proc.kill()
        self.worker_proc.join(timeout=2)
        self.assertFalse(self.worker_proc.is_alive())
        self.worker_proc.close()

    def open_mountinfo(self, path, *args, **kwargs):
        if os.fspath(path) != "/proc/self/mountinfo":
            return self.real_open(path, *args, **kwargs)
        if self.mountinfo_remaining is None or self.mountinfo_remaining > 0:
            if self.mountinfo_remaining is not None:
                self.mountinfo_remaining -= 1
            raise self.mountinfo_error
        return io.StringIO(self.mountinfo_text)

    def inject_mountinfo_error(self, error, persistent=False):
        self.mountinfo_error = OSError(error, "injected mountinfo failure")
        self.mountinfo_remaining = None if persistent else 1

    def stop(self):
        try:
            self.scenario.stop_all()
        except Exception as exc:
            return exc
        return None

    def assert_finished(self, root_removed=True):
        self.assertFalse(self.worker_proc.is_alive(), "stop_all leaked its real worker")
        self.daemon.kill.assert_called_once_with()
        self.daemon.wait.assert_called_once()
        self.reader.join.assert_called_once()
        if self.scenario.backend_touched:
            self.backend.assert_called_once_with(self.scenario.cleanup_binary, self.scenario)
        else:
            self.backend.assert_not_called()
        self.assertEqual(self.root.exists(), not root_removed)

    def assert_cleanup_failure(self, error, stages, cause):
        self.assertIsInstance(error, AssertionError)
        self.assertIn("cleanup failed:", str(error))
        self.assertIs(error.__cause__, cause)
        for stage in stages:
            self.assertIn(stage, str(error))
            self.assertIn(stage, self.output.getvalue())
        self.assertIn(str(cause), str(error))
        self.assertIn(str(cause), self.output.getvalue())

    def test_normal_stop_closes_worker_cleans_backend_and_removes_root(self):
        self.assertIsNone(self.stop())
        self.assert_finished()

    def test_backend_untouched_skips_backend_cleanup(self):
        self.scenario.backend_touched = False
        self.assertIsNone(self.stop())
        self.assert_finished()

    def test_one_shot_mountinfo_error_does_not_skip_cleanup(self):
        self.inject_mountinfo_error(errno.EIO)
        error = self.stop()
        self.assert_finished()
        self.assertEqual(self.mountinfo_remaining, 0)
        self.assert_cleanup_failure(error, ["unmount"], self.mountinfo_error)

    def test_mountinfo_error_still_reaps_worker_blocked_in_fifo_open(self):
        fifo = self.root / "blocked-fifo"
        os.mkfifo(fifo)
        handoff._ipc_send(
            self.scenario.worker._conn,
            ("open_file", {"path": str(fifo), "mode": "rb"}),
        )
        handoff.wait_until(
            lambda: Path(f"/proc/{self.worker_proc.pid}/wchan").read_text().strip()
            == "wait_for_partner",
            timeout=2,
            interval=0.01,
            description="scenario worker to block in FIFO open",
        )
        self.start_patch(
            "fuse_reload_handoff_test.MountWorker.close",
            side_effect=lambda: self.real_close(timeout=0.15),
        )
        self.inject_mountinfo_error(errno.EIO)
        started = time.monotonic()
        error = self.stop()
        self.assertLess(time.monotonic() - started, 2)
        self.assert_finished()
        self.assert_cleanup_failure(error, ["unmount"], self.mountinfo_error)

    def test_explicit_detach_error_does_not_skip_cleanup(self):
        first = OSError(errno.EACCES, "injected detach failure")
        self.start_patch("fuse_reload_handoff_test.detach_mount", side_effect=first)
        error = self.stop()
        self.assert_finished()
        self.assert_cleanup_failure(error, ["unmount"], first)

    def test_multiple_failures_report_unmount_backend_and_first_cause(self):
        first = OSError(errno.EIO, "injected detach failure")
        second = RuntimeError("injected backend failure")
        self.start_patch("fuse_reload_handoff_test.detach_mount", side_effect=first)
        self.backend.side_effect = second
        error = self.stop()
        self.assert_finished()
        self.assert_cleanup_failure(error, ["unmount", "backend cleanup"], first)
        self.assertIn(str(second), str(error))
        self.assertIn(str(second), self.output.getvalue())

    def test_worker_close_failure_does_not_skip_later_stages(self):
        first = RuntimeError("injected worker close failure")

        def close_then_fail(*args, **kwargs):
            self.real_close(*args, **kwargs)
            raise first

        self.start_patch(
            "fuse_reload_handoff_test.MountWorker.close", side_effect=close_then_fail
        )
        error = self.stop()
        self.assert_finished()
        self.assert_cleanup_failure(error, ["worker close"], first)

    def assert_mounted_root_retained(self, mount):
        self.mountinfo_text = f"1 0 0:1 / {mount} rw - fuse.curvinefs curvine rw\n"
        marker = mount / "sentinel"
        mount.mkdir(parents=True, exist_ok=True)
        marker.write_text("do not recurse")
        error = self.stop()
        self.rmtree.assert_not_called()
        self.assert_finished(root_removed=False)
        self.assertEqual(marker.read_text(), "do not recurse")
        self.assertIsInstance(error, AssertionError)
        self.assertIn("cleanup failed:", str(error))
        self.assertIn("local cleanup", str(error))
        self.assertIn("local cleanup", self.output.getvalue())

    def test_main_mount_prevents_recursive_local_deletion(self):
        self.assert_mounted_root_retained(self.scenario.mnt)

    def test_backend_cleanup_mount_prevents_recursive_local_deletion(self):
        self.assert_mounted_root_retained(self.root / "backend-cleanup" / "mnt")

    def test_persistent_mountinfo_error_retains_root_but_finishes_other_stages(self):
        self.inject_mountinfo_error(errno.EACCES, persistent=True)
        error = self.stop()
        self.assert_finished(root_removed=False)
        self.rmtree.assert_not_called()
        self.assert_cleanup_failure(error, ["unmount", "local cleanup"], self.mountinfo_error)

    def test_process_shutdown_failure_does_not_skip_other_stages(self):
        first = RuntimeError("injected process shutdown failure")
        self.daemon.poll.side_effect = first
        error = self.stop()
        self.assertFalse(self.worker_proc.is_alive())
        self.reader.join.assert_called_once()
        self.backend.assert_called_once()
        self.assertFalse(self.root.exists())
        self.assert_cleanup_failure(error, ["process shutdown"], first)

    def mock_successors(self, pids, errors=None):
        self.start_patch(
            "fuse_reload_handoff_test.process_pids_for_mount", side_effect=[pids, []]
        )
        real_kill = os.kill
        killed = []

        def kill(pid, sig):
            if pid not in pids:
                return real_kill(pid, sig)
            killed.append((pid, sig))
            if errors and pid in errors:
                raise errors[pid]

        self.start_patch("os.kill", side_effect=kill)
        return killed

    def test_daemon_wait_timeout_does_not_skip_successor_kill(self):
        first = handoff.subprocess.TimeoutExpired("tracked-daemon", 5)
        self.daemon.wait.side_effect = first
        pids = [self.worker_proc.pid + 1, self.worker_proc.pid + 2]
        killed = self.mock_successors(pids)
        error = self.stop()
        self.assertEqual(killed, [(pid, signal.SIGKILL) for pid in pids])
        self.assert_finished()
        self.assert_cleanup_failure(error, ["process wait"], first)

    def test_daemon_kill_failure_does_not_skip_wait_or_successor_kill(self):
        first = OSError(errno.EACCES, "injected daemon kill failure")
        self.daemon.kill.side_effect = first
        pids = [self.worker_proc.pid + 1]
        killed = self.mock_successors(pids)
        error = self.stop()
        self.assertEqual(killed, [(pid, signal.SIGKILL) for pid in pids])
        self.assert_finished()
        self.assert_cleanup_failure(error, ["process shutdown"], first)

    def test_successor_kill_failure_does_not_skip_remaining_successors(self):
        first = OSError(errno.EACCES, "injected successor kill failure")
        pids = [self.worker_proc.pid + 1, self.worker_proc.pid + 2]
        killed = self.mock_successors(pids, errors={pids[0]: first})
        error = self.stop()
        self.assertEqual(killed, [(pid, signal.SIGKILL) for pid in pids])
        self.assert_finished()
        self.assert_cleanup_failure(error, ["mount process shutdown"], first)

    def test_log_reader_failure_does_not_skip_backend_or_local_cleanup(self):
        first = RuntimeError("injected log reader failure")
        self.reader.join.side_effect = first
        error = self.stop()
        self.assert_finished()
        self.assert_cleanup_failure(error, ["log reader"], first)

    def test_local_cleanup_failure_is_reported_with_first_cause(self):
        first = OSError(errno.EACCES, "injected local cleanup failure")
        self.rmtree.side_effect = first
        error = self.stop()
        self.assert_finished(root_removed=False)
        self.assert_cleanup_failure(error, ["local cleanup"], first)

    def prepare_main(self, copy_failure):
        self.inject_mountinfo_error(errno.EIO)
        self.start_patch("fuse_reload_handoff_test.ensure_mount_namespace")
        self.start_patch("fuse_reload_handoff_test.resolve_binary", return_value=Path("/unused"))
        self.start_patch("fuse_reload_handoff_test.resolve_master_addrs", return_value="unused:0")
        self.start_patch("fuse_reload_handoff_test.MASTER_ADDR", handoff.MASTER_ADDR)
        self.constructor = self.start_patch(
            "fuse_reload_handoff_test.Scenario", return_value=self.scenario
        )
        self.copy = self.start_patch("fuse_reload_handoff_test.copy_binary", side_effect=copy_failure)
        return [self.start_patch(f"fuse_reload_handoff_test.{name}") for name in (
            "test_failed_handoff_unmount", "test_persist_failure_unmount",
            "test_sigterm_during_reload_request", "test_dir_handle_resume",
            "test_unsupported_state_version_retained",
        )]

    def test_real_main_preserves_case_failure_and_runs_later_cases(self):
        later = self.prepare_main(RuntimeError("original case failure"))
        self.assertEqual(handoff.main([]), 1)
        self.constructor.assert_called_once_with("thr01_09_replace_success", Path("/unused"))
        self.copy.assert_called_once_with(Path("/unused"), self.root / "curvine-fuse")
        self.assertIn("FAIL T-HR-01-09: original case failure", self.output.getvalue())
        self.assertEqual([case.call_count for case in later], [2, 1, 1, 1, 1])
        self.assert_finished()
        self.assertIn("unmount", self.output.getvalue())
        self.assertIn(str(self.mountinfo_error), self.output.getvalue())

    def test_real_main_preserves_sigterm_exit_and_does_not_run_later_cases(self):
        def terminate_this_process(*args):
            os.kill(os.getpid(), signal.SIGTERM)
            raise AssertionError("SIGTERM handler returned")

        later = self.prepare_main(terminate_this_process)
        previous = signal.signal(signal.SIGTERM, handoff._handle_sigterm)
        try:
            try:
                result = handoff.main([])
            except SystemExit as exc:
                result = exc
        finally:
            signal.signal(signal.SIGTERM, previous)
        self.assertIsInstance(result, SystemExit)
        self.assertEqual(result.code, 143)
        for case in later:
            case.assert_not_called()
        self.constructor.assert_called_once_with("thr01_09_replace_success", Path("/unused"))
        self.copy.assert_called_once_with(Path("/unused"), self.root / "curvine-fuse")
        self.assert_finished()
        self.assertIn("unmount", self.output.getvalue())
        self.assertIn(str(self.mountinfo_error), self.output.getvalue())

    def test_sigterm_during_unmount_still_finishes_remaining_cleanup(self):
        def terminate_this_process(*args):
            os.kill(os.getpid(), signal.SIGTERM)
            raise AssertionError("SIGTERM handler returned")

        self.start_patch(
            "fuse_reload_handoff_test.detach_mount", side_effect=terminate_this_process
        )
        previous = signal.signal(signal.SIGTERM, handoff._handle_sigterm)
        try:
            with self.assertRaises(SystemExit) as caught:
                self.scenario.stop_all()
        finally:
            signal.signal(signal.SIGTERM, previous)
        self.assertEqual(caught.exception.code, 143)
        self.assert_finished()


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
