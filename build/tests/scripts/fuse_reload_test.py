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
FUSE reload test script.

This script tests the hot reload functionality of curvine-fuse:
1. Check if /curvine-fuse is a curvine mount point
2. Create a file, write 1KB data, close, then read 100 bytes
3. Create another file and write 1KB data
3b. Take an exclusive flock that must survive the reload
4. Send USR1 signal to curvine-fuse process, sleep 3 seconds
5. Write 1KB to the file, then read and verify data matches
6. Continue reading the file and verify data matches
7. Verify the flock taken before the reload still works: a contender stays
   blocked while the holder holds it, the holder can unlock and re-lock, and
   a contender only acquires after the unlock (issue #2693)
8. Verify the reload left no state file behind in state_dir (issue #2716)

`fuse.state_dir` defaults to the OS temp directory, so the state-file check
looks there; set `CURVINE_FUSE_STATE_DIR` when the test cluster configures a
different directory.
9. Signal the next hot-restart successor while it is still restoring and check
   that the mount keeps serving (#2715)
10. Optional (CURVINE_FUSE_SIGNAL_TEST_SIGTERM=1): send SIGTERM in the same
    window and check that the path is unmounted instead of left dead
"""

import fcntl
import glob
import os
import sys
import tempfile
import time
import signal
import subprocess


# Mount path under test. Overridable so the scenario can run against a mount
# at any path (e.g. a non-root CI environment); defaults to the usual mount.
MNT_PATH = os.environ.get("CURVINE_FUSE_MNT", "/curvine-fuse")
KB_SIZE = 1024
STATE_FILE_PATTERN = "curvine_fuse_state_*.data"


def check_mount_point(mount_path):
    """Check if mount_path is a curvine FUSE mount point.
    
    Args:
        mount_path: Path to check
        
    Returns:
        tuple: (is_curvine_mount: bool, error_message: str)
    """
    if not os.path.exists(mount_path):
        return False, f"Mount path does not exist: {mount_path}"
    
    if not os.path.isdir(mount_path):
        return False, f"Mount path is not a directory: {mount_path}"
    
    # Check if it's a mount point using mountpoint command
    try:
        result = subprocess.run(
            ['mountpoint', '-q', mount_path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=5
        )
        if result.returncode != 0:
            return False, f"{mount_path} is not a mount point"
    except FileNotFoundError:
        return False, "mountpoint command not found"
    except Exception as e:
        return False, f"Failed to check mount point: {e}"
    
    # Check if it's a FUSE filesystem
    try:
        result = subprocess.run(
            ['findmnt', '-n', '-o', 'FSTYPE', mount_path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=5
        )
        if result.returncode == 0:
            fstype = result.stdout.strip()
            if 'fuse' not in fstype.lower():
                return False, f"{mount_path} is not a FUSE filesystem (type: {fstype})"
        else:
            # findmnt not available, try alternative method
            # Check /proc/mounts
            with open('/proc/mounts', 'r') as f:
                for line in f:
                    parts = line.split()
                    if len(parts) >= 3 and parts[1] == mount_path:
                        if 'fuse' not in parts[2].lower():
                            return False, f"{mount_path} is not a FUSE filesystem (type: {parts[2]})"
                        break
                else:
                    return False, f"{mount_path} not found in /proc/mounts"
    except Exception as e:
        return False, f"Failed to check filesystem type: {e}"
    
    return True, ""


def get_fuse_process_pid():
    """Get the PID of curvine-fuse process.
    
    Returns:
        int: Process PID, or None if not found
    """
    try:
        result = subprocess.run(
            ['pgrep', '-f', 'curvine-fuse'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=5
        )
        if result.returncode == 0:
            pids = [pid.strip() for pid in result.stdout.strip().split('\n') if pid.strip()]
            # Return the last PID (newest process)
            if pids:
                return int(pids[-1])
    except Exception as e:
        print(f"Warning: Failed to get fuse process PID: {e}")
    return None


def send_reload_signal(pid):
    """Send USR1 signal to the process for hot reload.

    Args:
        pid: Process ID

    Returns:
        bool: True if signal sent successfully
    """
    try:
        os.kill(pid, signal.SIGUSR1)
        print(f"Sent SIGUSR1 signal to process {pid}")
        return True
    except ProcessLookupError:
        print(f"Error: Process {pid} not found")
        return False
    except PermissionError:
        print(f"Error: Permission denied to send signal to process {pid}")
        return False
    except Exception as e:
        print(f"Error: Failed to send signal: {e}")
        return False


STATE_PATH_ENV = b"CURVINE_FUSE_STATE_PATH="
FUSE_BINARY = b"curvine-fuse"
PROBE_NAME = ".fuse_reload_signal_probe"
# Signals SignalWatch::install arms, used to read the startup phase back from
# /proc/<pid>/status.
ARMED_SIGNALS = {signal.SIGTERM, signal.SIGUSR1}
# Open handles a restoring successor has to reopen, one RPC each. Enough to keep
# the startup window open for the second signal; override with
# CURVINE_FUSE_SIGNAL_TEST_FILES.
RESTORE_FILES = int(os.environ.get("CURVINE_FUSE_SIGNAL_TEST_FILES", "500"))


def list_fuse_pids():
    """Return the PIDs of running curvine-fuse daemons.

    Matches argv[0] rather than the whole command line, so helper scripts such as
    curvine-fuse.sh are not mistaken for the daemon. Reads /proc directly to find
    a successor within a few milliseconds; the startup window is short.

    Returns:
        list: PIDs, in /proc order
    """
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/cmdline", "rb") as f:
                argv0 = f.read().split(b"\0", 1)[0]
        except OSError:
            continue
        if os.path.basename(argv0) == FUSE_BINARY:
            pids.append(int(entry))
    return pids


def is_restore_successor(pid):
    """Check whether pid inherited a hot-restart state file.

    The successor is the only process that carries CURVINE_FUSE_STATE_PATH in its
    environment, so this tells a restoring successor from an unrelated daemon.
    """
    try:
        with open(f"/proc/{pid}/environ", "rb") as f:
            return STATE_PATH_ENV in f.read()
    except OSError:
        return False


def caught_signals(pid):
    """Return the signal numbers pid catches, from /proc/<pid>/status SigCgt.

    The kernel exports one bit per signal (bit signum-1) for handlers a process
    has installed, which is the only rendering of that state available from
    outside the process.
    """
    try:
        with open(f"/proc/{pid}/status", "r") as f:
            for line in f:
                if line.startswith("SigCgt:"):
                    mask = int(line.split()[1], 16)
                    return {
                        signum for signum in range(1, 65) if mask & (1 << (signum - 1))
                    }
    except (OSError, ValueError, IndexError):
        return set()
    return set()


def wait_for_armed_successor(exclude, timeout=30.0):
    """Wait for a hot-restart successor that has already armed its handlers.

    Keying on CURVINE_FUSE_STATE_PATH alone is not enough: it is set for the whole
    life of the process, so the signal could land either after the successor had
    finished restoring and started serving (a plain reload, which passes without
    testing anything) or before it reached SignalWatch::install() (a default-action
    kill, which reports the #2715 symptom against fixed code).

    The handler mask pins the phase. The handlers are installed as the first
    statement of run_mount's block_on, before the handshake and before the restore,
    so an armed successor is inside the startup window; signalling the moment the
    bits appear keeps the stroke there, and the held open handles keep that window
    open long enough to hit. The log cannot serve this purpose: Logger uses
    tracing_appender::non_blocking, so its lines reach the file from a worker
    thread and cannot delimit a window this narrow.

    Args:
        exclude: PIDs that are already accounted for
        timeout: Seconds to wait

    Returns:
        int: successor PID, or None
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        for pid in list_fuse_pids():
            if pid in exclude or not is_restore_successor(pid):
                continue
            if ARMED_SIGNALS.issubset(caught_signals(pid)):
                return pid
        time.sleep(0.002)
    return None


def wait_until_serving(timeout=30.0):
    """Wait until the mount serves a write-then-read round trip.

    Returns:
        tuple: (ok, last_error)
    """
    probe = os.path.join(MNT_PATH, PROBE_NAME)
    payload = generate_test_data(KB_SIZE)
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            with open(probe, "wb") as f:
                f.write(payload)
            with open(probe, "rb") as f:
                if f.read(KB_SIZE) == payload:
                    os.remove(probe)
                    return True, None
        except OSError as e:
            last_error = e
        time.sleep(0.2)
    return False, last_error


def wait_until_reload_settled(timeout=60.0, stable_polls=3):
    """Wait until the mount serves and no reload is still in flight.

    A SIGUSR1 queued during the restore makes the successor reload once more
    after it starts serving, so a probe that succeeds between the two restores
    is not the end state: the steps after this one would then run against a
    mount that is being swapped again. Requiring the same daemon pid set on
    `stable_polls` consecutive probes waits for the final process instead of
    hoping the first successful probe happens to be it.

    Args:
        timeout: Total time to wait
        stable_polls: Consecutive probes that must agree on the pid set

    Returns:
        tuple: (ok, last_error)
    """
    deadline = time.time() + timeout
    last_error = None
    previous = None
    stable = 0
    while time.time() < deadline:
        pids = sorted(list_fuse_pids())
        ok, last_error = wait_until_serving(timeout=1.0)
        if ok and pids and pids == previous:
            stable += 1
            if stable >= stable_polls:
                return True, None
        else:
            stable = 0
        previous = pids
    return False, last_error


def mount_listed():
    """Check whether the mount still appears in the table, mounted or dead."""
    with open("/proc/self/mountinfo", "r") as f:
        return any(
            line.split()[4] == MNT_PATH for line in f if len(line.split()) > 4
        )


def hold_open_files(directory, count):
    """Create count files and keep them open.

    The successor reopens every persisted handle with one RPC during its restore,
    so open handles are what make the startup window long enough to signal into.
    Without them the window can close before the second signal is sent.

    Args:
        directory: Directory to create inside the mount
        count: Number of handles to hold

    Returns:
        list: open file descriptors
    """
    os.makedirs(directory, exist_ok=True)
    payload = b"A" * 512
    fds = []
    for i in range(count):
        path = os.path.join(directory, f"f{i}")
        with open(path, "wb") as f:
            f.write(payload)
        fds.append(os.open(path, os.O_RDONLY))
    return fds


def release_open_files(directory, fds):
    """Close held descriptors and remove the directory, ignoring a dead mount."""
    for fd in fds:
        try:
            os.close(fd)
        except OSError:
            pass
    try:
        for name in os.listdir(directory):
            os.remove(os.path.join(directory, name))
        os.rmdir(directory)
    except OSError as e:
        print(f"WARNING: failed to clean up {directory}: {e}")
def resolve_state_dir():
    """Return the directory curvine-fuse keeps its reload state file in.

    Returns:
        str: Directory path used by fuse.state_dir
    """
    return os.environ.get("CURVINE_FUSE_STATE_DIR") or tempfile.gettempdir()


def list_state_files(state_dir):
    """List the reload state files currently present in state_dir.

    The directory is escaped before globbing: `state_dir` is a literal path and
    may contain glob metacharacters (e.g. `/tmp/state[reload]`), which would
    otherwise turn the search into a pattern and hide a leftover file.

    Args:
        state_dir: Directory to inspect

    Returns:
        list: Sorted state file paths
    """
    return sorted(glob.glob(os.path.join(glob.escape(state_dir), STATE_FILE_PATTERN)))


def check_no_state_file_left(state_dir, files_before_reload):
    """Verify a successful reload did not leave its state file behind.

    The state file only exists while a reload is in progress: the successor
    removes it once its restore succeeded (issue #2716). Only new files are
    reported, so leftovers from an unrelated earlier run cannot fail this test.

    Args:
        state_dir: Directory used by fuse.state_dir
        files_before_reload: State files present before SIGUSR1 was sent

    Returns:
        bool: True if no new state file remains
    """
    files_after_reload = list_state_files(state_dir)
    leftover = [f for f in files_after_reload if f not in files_before_reload]
    if leftover:
        print(f"ERROR: hot reload left state file(s) in {state_dir}: {leftover}")
        return False

    print(f"\u2713 No reload state file left in {state_dir} after the reload")
    return True


def generate_test_data(size):
    """Generate test data of specified size.
    
    Args:
        size: Size in bytes
        
    Returns:
        bytes: Test data
    """
    # Generate predictable test data
    pattern = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789" * ((size // 36) + 1)
    return pattern[:size]


def verify_data(data, expected_size, file_path):
    """Verify data matches expected pattern.
    
    Args:
        data: Data to verify
        expected_size: Expected size
        file_path: File path for error message
        
    Returns:
        bool: True if data matches
    """
    if len(data) != expected_size:
        print(f"Error: Data size mismatch for {file_path}: expected {expected_size}, got {len(data)}")
        return False
    
    expected = generate_test_data(expected_size)
    if data != expected:
        print(f"Error: Data content mismatch for {file_path}")
        # Show first difference
        for i, (a, b) in enumerate(zip(data, expected)):
            if a != b:
                print(f"  First difference at byte {i}: got {a:02x}, expected {b:02x}")
                break
        return False
    
    return True


def test_signal_during_restore():
    """Signal a hot-restart successor while it is still restoring (#2715).

    The successor inherits the only /dev/fuse fd. A signal that reaches it before
    FuseSession::run waits for signals used to kill it, and the kernel then aborts
    the connection: the path stays in mountinfo but every operation fails with
    ENOTCONN. A SIGUSR1 in that window must instead queue up and start another
    reload once the restore is done.

    Returns:
        bool: True when the mount still serves afterwards
    """
    print("\n[Step 9] Signalling a hot-restart successor before it serves...")

    holders = list_fuse_pids()
    if not holders:
        print("ERROR: no curvine-fuse process found")
        return False
    old_pid = max(holders)
    print(f"  Current daemon: PID {old_pid}")

    # Open handles are what a restoring successor has to reopen one RPC at a time,
    # so they keep the startup window open while the second signal is sent.
    hold_dir = os.path.join(MNT_PATH, "curvine_fuse_reload_signal_dir")
    fds = []
    try:
        fds = hold_open_files(hold_dir, RESTORE_FILES)
        print(f"  Holding {len(fds)} open files to widen the restore window")

        try:
            os.kill(old_pid, signal.SIGUSR1)
        except OSError as e:
            print(f"ERROR: failed to send the reload signal: {e}")
            return False
        print("  Sent SIGUSR1, waiting for the successor to appear...")

        successor = wait_for_armed_successor({old_pid})
        if successor is None:
            print(
                "ERROR: no successor armed its signal handlers within 30s "
                "(it never started, or it never reached SignalWatch::install)"
            )
            return False
        print(f"  Successor: PID {successor}, handlers armed, still restoring; signalling it now")

        # This is the window under test: handlers are installed but the successor
        # does not serve yet, so before #2715 this signal killed it.
        try:
            os.kill(successor, signal.SIGUSR1)
        except ProcessLookupError:
            print(
                f"ERROR: successor PID {successor} was already gone before it could "
                "be signalled; it died during startup"
            )
            return False
        except OSError as e:
            print(f"ERROR: failed to signal the successor: {e}")
            return False

        # The queued SIGUSR1 makes the successor reload once more after it serves,
        # so wait for the final pid instead of the first successful probe.
        ok, last_error = wait_until_reload_settled(timeout=60.0)
    finally:
        release_open_files(hold_dir, fds)

    if ok:
        print("  OK: the mount still serves after a signal during the restore")
        return True

    print(f"ERROR: the mount stopped serving: {last_error}")
    if mount_listed():
        print(
            "  The path is still in the mount table but I/O fails: this is the dead "
            "mount from #2715 (kernel aborted the FUSE connection)"
        )
        print("  Recover with: umount -l " + MNT_PATH)
    return False


def test_sigterm_during_restore():
    """A SIGTERM during the restore must unmount instead of leaving a dead mount.

    Destructive: it stops the daemon under test. Only runs when
    CURVINE_FUSE_SIGNAL_TEST_SIGTERM=1, and restarts the mount through
    build/bin/curvine-fuse.sh afterwards so the rest of the suite can continue.

    Returns:
        bool: True when the path was unmounted cleanly
    """
    print("\n[Step 10] Sending SIGTERM to a hot-restart successor before it serves...")

    holders = list_fuse_pids()
    if not holders:
        print("ERROR: no curvine-fuse process found")
        return False
    old_pid = max(holders)

    hold_dir = os.path.join(MNT_PATH, "curvine_fuse_reload_signal_dir")
    fds = []
    try:
        fds = hold_open_files(hold_dir, RESTORE_FILES)

        try:
            os.kill(old_pid, signal.SIGUSR1)
        except OSError as e:
            print(f"ERROR: failed to send the reload signal: {e}")
            return False

        successor = wait_for_armed_successor({old_pid})
        if successor is None:
            print(
                "ERROR: no successor armed its signal handlers within 30s "
                "(it never started, or it never reached SignalWatch::install)"
            )
            return False
        print(f"  Successor: PID {successor}, handlers armed, still restoring; sending SIGTERM")

        try:
            os.kill(successor, signal.SIGTERM)
        except OSError as e:
            print(f"ERROR: failed to signal the successor: {e}")
            return False
    finally:
        release_open_files(hold_dir, fds)

    deadline = time.time() + 30.0
    unmounted = False
    while time.time() < deadline:
        if not mount_listed():
            unmounted = True
            break
        time.sleep(0.2)

    result = unmounted
    if unmounted:
        print("  OK: the mount was removed instead of being left dead")
    else:
        serving, last_error = wait_until_serving(timeout=1.0)
        if serving:
            print("  OK: the mount still serves (the signal gained nothing)")
            result = True
        else:
            print(f"ERROR: SIGTERM during the restore left a dead mount: {last_error}")

    restore_mount()
    return result


def restore_mount():
    """Restart the daemon so later tests still have a mount.

    Returns:
        bool: True when the mount serves again
    """
    launcher = os.path.normpath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "bin", "curvine-fuse.sh")
    )
    if not os.access(launcher, os.X_OK):
        print(f"WARNING: {launcher} not usable; restart the mount manually")
        return False

    print(f"  Restarting the mount through {launcher}")
    subprocess.run([launcher, "restart", "-d"], check=False)
    ok, last_error = wait_until_serving(timeout=120.0)
    if not ok:
        print(f"WARNING: the mount did not come back: {last_error}")
    return ok

def contender_flock_succeeds(file_path):
    """Whether a contender can take an exclusive flock on file_path right now.

    Uses `flock -n` in a subprocess: exit code 0 means the lock was free and
    the command ran, exit code 1 means a holder still owns the lock.

    Args:
        file_path: File to try to lock

    Returns:
        bool: True if the contender acquired the lock
    """
    try:
        result = subprocess.run(
            ['flock', '-n', file_path, '-c', 'true'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=10
        )
        return result.returncode == 0
    except Exception as e:
        print(f"WARNING: Failed to run flock contender on {file_path}: {e}")
        return False


def main():
    """Main test function."""
    print("=" * 60)
    print("FUSE Reload Test")
    print("=" * 60)
    
    # Step 1: Check if /curvine-fuse is a curvine mount point
    print("\n[Step 1] Checking if /curvine-fuse is a curvine mount point...")
    is_mount, error_msg = check_mount_point(MNT_PATH)
    if not is_mount:
        print(f"ERROR: {error_msg}")
        sys.exit(1)
    print(f"✓ {MNT_PATH} is a FUSE mount point")
    
    # Step 2: Create a file, write 1KB data, then read 100 bytes (keep file open)
    print("\n[Step 2] Creating file1, writing 1KB data, then reading 100 bytes (keeping file open)...")
    file1_path = os.path.join(MNT_PATH, "curvine_fuse_reload_test_file1.txt")
    test_data_1kb = generate_test_data(KB_SIZE)
    file1_f = None
    
    try:
        # Write data
        with open(file1_path, 'wb') as f:
            f.write(test_data_1kb)
        print(f"✓ Created {file1_path} and wrote 1KB data")
        
        # Open for reading and read 100 bytes, but keep file open
        file1_f = open(file1_path, 'rb')
        read_data = file1_f.read(100)
        if verify_data(read_data, 100, file1_path):
            print(f"✓ Read 100 bytes from {file1_path}, data matches (file kept open)")
            # Store file handle ID for verification
            file1_f_id_before = id(file1_f)
            print(f"  File handle ID before reload: {file1_f_id_before}")
        else:
            print(f"ERROR: Data verification failed for {file1_path}")
            if file1_f:
                file1_f.close()
            sys.exit(1)
    except Exception as e:
        print(f"ERROR: Failed to create/read file1: {e}")
        if file1_f:
            file1_f.close()
        sys.exit(1)
    
    # Step 3: Create another file and write 1KB data (keep file open in read-write mode)
    print("\n[Step 3] Creating file2 and writing 1KB data (keeping file open in read-write mode)...")
    file2_path = os.path.join(MNT_PATH, "curvine_fuse_reload_test_file2.txt")
    test_data_2kb = generate_test_data(KB_SIZE)
    file2_f = None
    
    try:
        # Open in read-write mode so we can use the same handle after reload
        file2_f = open(file2_path, 'w+b')  # Use w+b to allow read and write
        file2_f.write(test_data_2kb)
        file2_f.flush()  # Ensure data is written
        print(f"✓ Created {file2_path} and wrote 1KB data (file kept open in read-write mode)")
        # Store file handle ID for verification
        file2_f_id_before = id(file2_f)
        print(f"  File handle ID before reload: {file2_f_id_before}")
    except Exception as e:
        print(f"ERROR: Failed to create file2: {e}")
        if file1_f:
            file1_f.close()
        if file2_f:
            file2_f.close()
        sys.exit(1)
    
    # Step 3b: Take an exclusive flock that must survive the reload (#2693)
    print("\n[Step 3b] Taking an exclusive flock on file3 (must survive the hot reload)...")
    file3_path = os.path.join(MNT_PATH, "curvine_fuse_reload_test_file3.txt")
    file3_f = None

    try:
        with open(file3_path, 'wb') as f:
            f.write(generate_test_data(KB_SIZE))
        file3_f = open(file3_path, 'rb')
        fcntl.flock(file3_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        print(f"✓ flock(LOCK_EX) held on {file3_path} before the reload")
    except Exception as e:
        print(f"ERROR: Failed to take the flock on file3: {e}")
        for handle in (file1_f, file2_f, file3_f):
            if handle:
                handle.close()
        sys.exit(1)

    # Step 4: Send USR1 signal to curvine-fuse process, sleep 3 seconds
    print("\n[Step 4] Sending USR1 signal to curvine-fuse process for hot reload...")
    fuse_pid = get_fuse_process_pid()
    if fuse_pid is None:
        print("ERROR: Could not find curvine-fuse process")
        sys.exit(1)
    
    print(f"Found curvine-fuse process: PID {fuse_pid}")
    state_dir = resolve_state_dir()
    state_files_before_reload = list_state_files(state_dir)
    print(f"Reload state files in {state_dir} before the reload: {state_files_before_reload}")
    if not send_reload_signal(fuse_pid):
        print("ERROR: Failed to send reload signal")
        sys.exit(1)

    print("Sleeping 3 seconds for hot reload to complete...")
    time.sleep(3)
    print("✓ Hot reload completed")

    # Verify file handles are still the same after reload
    file1_f_id_after = id(file1_f)
    file2_f_id_after = id(file2_f)
    print(f"\n  File handle IDs after reload:")
    print(f"    file1_f: {file1_f_id_after} (same handle: {file1_f_id_after == file1_f_id_before})")
    print(f"    file2_f: {file2_f_id_after} (same handle: {file2_f_id_after == file2_f_id_before})")
    
    # Verify handles are actually the same Python objects
    if file1_f_id_after != file1_f_id_before:
        print(f"  WARNING: file1_f handle changed after reload!")
    if file2_f_id_after != file2_f_id_before:
        print(f"  WARNING: file2_f handle changed after reload!")
    
    # Step 5: Write 1KB to file2 using the open file handle, then read and verify
    print("\n[Step 5] Writing 1KB to file2 (using open file handle), then reading and verifying...")
    test_data_2kb_new = generate_test_data(KB_SIZE)
    
    try:
        # Use the same file2_f handle that was opened before reload
        # Write new data to file2 (overwrite existing data)
        file2_f.seek(0)  # Seek to beginning
        file2_f.write(test_data_2kb_new)
        file2_f.flush()  # Ensure data is written
        print(f"✓ Wrote 1KB data to {file2_path} (using same file handle from before reload)")
        print(f"  File handle ID: {id(file2_f)} (should be same as before: {file2_f_id_before == id(file2_f)})")
        
        # Read and verify - should match the newly written data
        file2_f.seek(0)  # Seek to beginning for reading
        read_data = file2_f.read(KB_SIZE)
        if read_data == test_data_2kb_new:
            print(f"✓ Read 1KB from {file2_path}, data matches written data")
        else:
            print(f"ERROR: Data verification failed for {file2_path}")
            print(f"  Expected size: {len(test_data_2kb_new)}, got: {len(read_data)}")
            # Show first difference
            for i, (a, b) in enumerate(zip(read_data, test_data_2kb_new)):
                if a != b:
                    print(f"  First difference at byte {i}: got {a:02x}, expected {b:02x}")
                    break
            file2_f.close()
            if file1_f:
                file1_f.close()
            sys.exit(1)
    except Exception as e:
        print(f"ERROR: Failed to write/read file2: {e}")
        if file2_f:
            file2_f.close()
        if file1_f:
            file1_f.close()
        sys.exit(1)
    
    # Step 6: Continue reading file1 using the open file handle and verify data matches
    print("\n[Step 6] Continuing to read file1 (using open file handle) and verify data matches...")
    try:
        # file1_f is still open from Step 2, continue reading from current position
        # Current position should be at byte 100 (after reading 100 bytes)
        # Verify we're still using the same handle
        file1_f_id_step6 = id(file1_f)
        print(f"  File handle ID in Step 6: {file1_f_id_step6} (should be same as before: {file1_f_id_step6 == file1_f_id_before})")
        if file1_f_id_step6 != file1_f_id_before:
            print(f"  WARNING: file1_f handle changed in Step 6!")
        
        # Read the remaining data (1KB - 100 bytes = 924 bytes)
        remaining_data = file1_f.read(KB_SIZE - 100)
        if len(remaining_data) != KB_SIZE - 100:
            print(f"ERROR: Expected {KB_SIZE - 100} bytes, got {len(remaining_data)}")
            if file1_f:
                file1_f.close()
            if file2_f:
                file2_f.close()
            sys.exit(1)
        
        # Verify the remaining data matches the expected pattern
        # The remaining data should be bytes 100-1023 of the original test_data_1kb
        expected_remaining = test_data_1kb[100:]
        if remaining_data == expected_remaining:
            print(f"✓ Read remaining {KB_SIZE - 100} bytes from {file1_path}, data matches")
        else:
            print(f"ERROR: Data verification failed for remaining data in {file1_path}")
            # Show first difference
            for i, (a, b) in enumerate(zip(remaining_data, expected_remaining)):
                if a != b:
                    print(f"  First difference at byte {i+100}: got {a:02x}, expected {b:02x}")
                    break
            if file1_f:
                file1_f.close()
            if file2_f:
                file2_f.close()
            sys.exit(1)
        
        # Verify we've read all data
        eof_data = file1_f.read(1)
        if eof_data:
            print(f"WARNING: Expected EOF but got more data from {file1_path}")
        else:
            print(f"✓ Reached EOF for {file1_path}")
    except Exception as e:
        print(f"ERROR: Failed to read remaining data from file1: {e}")
        if file1_f:
            file1_f.close()
        if file2_f:
            file2_f.close()
        sys.exit(1)
    finally:
        # Close file handles
        if file1_f:
            file1_f.close()
        if file2_f:
            file2_f.close()

    # Step 7: Verify the flock held across the reload still behaves correctly
    # (#2693). A reload must not change the holder's master-side client id:
    # the unlock has to reach the master, a contender must stay blocked while
    # the holder holds the lock, and a re-lock must not hit the ghost of the
    # pre-reload lock.
    #
    # Note on the first check below: a same-mount contender is refused by the
    # kernel's local flock table before the request ever reaches the master
    # (FUSE_FLOCK_LOCKS is negotiated, so the kernel keeps its own view). The
    # checks that actually exercise the #2693 fix are the post-unlock contender
    # attempt and the holder's own re-lock of the same fd, both of which issue
    # FUSE requests that must match the master-side records under the adopted
    # client id.
    print("\n[Step 7] Verifying the flock held across the reload still works...")
    try:
        if contender_flock_succeeds(file3_path):
            print("ERROR: A contender took the exclusive lock while the holder still holds it")
            sys.exit(1)
        print("✓ Contender stays blocked while the holder holds the flock")

        fcntl.flock(file3_f, fcntl.LOCK_UN)
        print("✓ Holder unlocked the flock taken before the reload")

        if not contender_flock_succeeds(file3_path):
            print("ERROR: Contender still blocked after the holder unlocked:")
            print("  the unlock did not reach the master under the adopted client id")
            sys.exit(1)
        print("✓ Contender acquired the flock after the holder unlocked")

        fcntl.flock(file3_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        print("✓ Holder re-locked without EAGAIN from its own pre-reload lock")
    except (OSError, IOError) as e:
        print(f"ERROR: flock operation on file3 failed: {e}")
        sys.exit(1)
    finally:
        try:
            fcntl.flock(file3_f, fcntl.LOCK_UN)
        except (OSError, IOError):
            pass
        file3_f.close()

    # Step 8: the reload must not leave its state file behind (issue #2716)
    print("\n[Step 8] Verifying the reload left no state file behind...")
    if not check_no_state_file_left(state_dir, state_files_before_reload):
        sys.exit(1)

    # Cleanup
    print("\n[Cleanup] Removing test files...")
    try:
        if os.path.exists(file1_path):
            os.remove(file1_path)
            print(f"✓ Removed {file1_path}")
        if os.path.exists(file2_path):
            os.remove(file2_path)
            print(f"✓ Removed {file2_path}")
        if os.path.exists(file3_path):
            os.remove(file3_path)
            print(f"✓ Removed {file3_path}")
    except Exception as e:
        print(f"WARNING: Failed to cleanup test files: {e}")

    # Step 9: a signal that reaches the next successor while it is restoring
    # must be queued instead of killing it and leaving a dead mount (#2715).
    if not test_signal_during_restore():
        print("\n" + "=" * 60)
        print("FUSE reload signal test FAILED")
        sys.exit(1)

    # Step 10: the same window with SIGTERM. Opt-in because it stops the daemon
    # under test and needs the launcher to bring the mount back.
    if os.environ.get("CURVINE_FUSE_SIGNAL_TEST_SIGTERM") == "1":
        if not test_sigterm_during_restore():
            print("\n" + "=" * 60)
            print("FUSE reload SIGTERM test FAILED")
            sys.exit(1)
    else:
        print(
            "\n[Step 10] SIGTERM during restore skipped "
            "(set CURVINE_FUSE_SIGNAL_TEST_SIGTERM=1 to run it; it stops the daemon)"
        )

    print("\n" + "=" * 60)
    print("All tests passed! ✓")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())

