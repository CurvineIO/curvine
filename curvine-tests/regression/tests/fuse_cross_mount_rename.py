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

"""Regression for namespace lookups across independently mounted FUSE clients."""

import ctypes
import errno
import os
from pathlib import Path
import platform
import shutil
import sys
import tempfile

AT_FDCWD = -100
RENAME_NOREPLACE = 1
PAYLOAD = b"cross-mount rename\n"


def _syscall_nr_renameat2() -> int:
    table = {
        "x86_64": 316,
        "aarch64": 276,
    }
    machine = platform.machine()
    if machine not in table:
        raise OSError(
            errno.ENOSYS,
            f"unsupported architecture for raw renameat2 syscall: {machine}",
        )
    return table[machine]


def renameat2_noreplace(src: Path, dst: Path) -> None:
    """Invoke renameat2(AT_FDCWD, src, AT_FDCWD, dst, RENAME_NOREPLACE)."""
    libc = ctypes.CDLL(None, use_errno=True)
    src_b = os.fsencode(src)
    dst_b = os.fsencode(dst)

    glibc_fn = getattr(libc, "renameat2", None)
    if glibc_fn is not None:
        glibc_fn.argtypes = [
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_uint,
        ]
        glibc_fn.restype = ctypes.c_int
        ret = int(glibc_fn(AT_FDCWD, src_b, AT_FDCWD, dst_b, RENAME_NOREPLACE))
    else:
        syscall_fn = libc.syscall
        syscall_fn.restype = ctypes.c_long
        ret = int(
            syscall_fn(
                _syscall_nr_renameat2(),
                ctypes.c_int(AT_FDCWD),
                ctypes.c_char_p(src_b),
                ctypes.c_int(AT_FDCWD),
                ctypes.c_char_p(dst_b),
                ctypes.c_uint(RENAME_NOREPLACE),
            )
        )

    if ret != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), str(dst))


def assert_missing(path: Path) -> None:
    try:
        path.stat()
    except FileNotFoundError:
        return
    raise AssertionError(f"stale path remains visible after rename: {path}")


def assert_payload(path: Path) -> None:
    data = path.read_bytes()
    if data != PAYLOAD:
        raise AssertionError(f"unexpected content at {path}: {data!r}")


def run_sequence(first: Path, second: Path) -> None:
    if first.stat().st_dev == second.stat().st_dev:
        raise SystemExit("expected independent mounts with different device numbers")

    root = Path(tempfile.mkdtemp(prefix="curvine-rename-1505-", dir=first))
    other = second / root.name
    try:
        (root / "A").mkdir()
        (root / "B").mkdir()
        (root / "A" / "f").write_bytes(PAYLOAD)
        if not (other / "A" / "f").exists():
            raise RuntimeError("mounts do not expose the same test directory")
        assert_payload(other / "A" / "f")

        os.rename(root / "A" / "f", root / "B" / "f")
        assert_missing(root / "A" / "f")
        assert_missing(other / "A" / "f")
        assert_payload(other / "B" / "f")

        os.rename(other / "B" / "f", other / "A" / "f")
        assert_missing(other / "B" / "f")
        assert_payload(other / "A" / "f")
        assert_payload(root / "A" / "f")

        renameat2_noreplace(root / "A" / "f", root / "B" / "f")
        assert_missing(root / "A" / "f")
        assert_missing(other / "A" / "f")
        assert_payload(root / "B" / "f")
        assert_payload(other / "B" / "f")
        print("PASS: independent-mount rename sequence")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit(f"usage: {sys.argv[0]} MOUNT1 MOUNT2")
    first, second = map(Path, sys.argv[1:])
    run_sequence(first, second)


if __name__ == "__main__":
    main()
