#!/usr/bin/env python3
# -*- coding: utf-8 -*-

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
#

"""
FUSE hot reload rename test script (#2692).

An open file handle must stay bound to the file it was opened on across a
SIGUSR1 hot reload. The successor reopens the handle from the restored
dcache path and verifies the reopened file's identity.

1. rename: `mv a.log a.log.1` before the reload. The open-time name is gone,
   so restoring from the stale snapshot path loses the mount; the restored
   dcache path must keep the handle on the original file.
2. rename + reuse: after the rename a new `a.log` is created. The reload must
   not rebind the fd to the new file that now owns the old name.

Each scenario writes a 1 MiB file of 'A', opens it read-only and reads 100
bytes, renames it, sends SIGUSR1, then reads 16 bytes at 768 KiB through the
same fd - a range the first read did not pull into the page cache, so the
read reaches the successor.
"""

import os
import shutil
import signal
import subprocess
import sys
import time


MNT_PATH = "/curvine-fuse"
FILE_SIZE = 1 << 20
READ_OFFSET = 768 * 1024
READ_LEN = 16
RELOAD_TIMEOUT = 30
SETTLE_SECONDS = 3


def get_fuse_pids():
    """Return the pids of curvine-fuse processes, oldest first."""
    try:
        result = subprocess.run(
            ['pgrep', '-f', 'curvine-fuse'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=5
        )
        if result.returncode == 0:
            return [int(pid) for pid in result.stdout.split() if pid.strip()]
    except Exception as e:
        print(f"Warning: Failed to get curvine-fuse pids: {e}")
    return []


def wait_for_reload(old_pid, timeout):
    """Wait until the old fuse process is gone and a successor is running."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        pids = get_fuse_pids()
        if pids and old_pid not in pids:
            return pids[0]
        time.sleep(0.5)
    return None


def run_scenario(name, scenario_dir, create_new_file):
    """Run one reload scenario. Returns True on success."""
    print(f"\n[{name}] creating file, opening fd, renaming, reloading...")
    os.makedirs(scenario_dir, exist_ok=True)
    a_log = os.path.join(scenario_dir, "a.log")

    with open(a_log, "wb") as f:
        f.write(b"A" * FILE_SIZE)

    fd = os.open(a_log, os.O_RDONLY)
    try:
        # Touch the file so a handle exists, without caching the verified range.
        os.pread(fd, 100, 0)
        os.rename(a_log, a_log + ".1")
        if create_new_file:
            with open(a_log, "wb") as f:
                f.write(b"B" * FILE_SIZE)
        print(f"[{name}] renamed a.log -> a.log.1"
              + (", created a new a.log of 'B'" if create_new_file else ""))

        pids = get_fuse_pids()
        if not pids:
            print(f"ERROR [{name}]: no curvine-fuse process found")
            return False
        old_pid = pids[0]
        os.kill(old_pid, signal.SIGUSR1)
        print(f"[{name}] sent SIGUSR1 to pid {old_pid}")

        new_pid = wait_for_reload(old_pid, RELOAD_TIMEOUT)
        if new_pid is None:
            print(f"ERROR [{name}]: hot reload did not complete within {RELOAD_TIMEOUT}s")
            return False
        print(f"[{name}] successor pid {new_pid} running, waiting for state restore...")
        time.sleep(SETTLE_SECONDS)

        if not os.path.ismount(MNT_PATH):
            print(f"ERROR [{name}]: mount {MNT_PATH} is gone after the reload")
            return False

        expected = b"A" * READ_LEN
        data = os.pread(fd, READ_LEN, READ_OFFSET)
        if data != expected:
            print(f"ERROR [{name}]: read after reload returned {data!r}, expected {expected!r}")
            return False
        print(f"[{name}] mount survived and the fd still reads the original file")
        return True
    finally:
        os.close(fd)


def main():
    """Entry point. Returns 0 on success."""
    print("=" * 60)
    print("FUSE Hot Reload Rename Test (#2692)")
    print("=" * 60)

    if not os.path.ismount(MNT_PATH):
        print(f"ERROR: {MNT_PATH} is not a mount point")
        return 1

    base_dir = os.path.join(MNT_PATH, f"fuse_reload_rename_test_{os.getpid()}")
    try:
        ok = run_scenario("rename", os.path.join(base_dir, "rename"), False)
        if not ok:
            return 1

        ok = run_scenario("rename + reuse", os.path.join(base_dir, "reuse"), True)
        if not ok:
            return 1
    finally:
        shutil.rmtree(base_dir, ignore_errors=True)

    print("\n" + "=" * 60)
    print("All scenarios passed! ✓")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
