#!/usr/bin/env python3
"""Regression for namespace lookups across independently mounted FUSE clients."""

import ctypes
import os
from pathlib import Path
import shutil
import sys
import tempfile


def main():
    if len(sys.argv) != 3:
        raise SystemExit(f"usage: {sys.argv[0]} MOUNT1 MOUNT2")
    first, second = map(Path, sys.argv[1:])
    if first.stat().st_dev == second.stat().st_dev:
        raise SystemExit("expected independent mounts with different device numbers")

    root = Path(tempfile.mkdtemp(prefix="curvine-rename-1505-", dir=first))
    other = second / root.name
    try:
        (root / "A").mkdir()
        (root / "B").mkdir()
        (root / "A" / "f").write_bytes(b"cross-mount rename\n")
        if (other / "A" / "f").read_bytes() != b"cross-mount rename\n":
            raise RuntimeError("mounts do not expose the same test directory")
        os.rename(root / "A" / "f", root / "B" / "f")
        (other / "B" / "f").read_bytes()
        os.rename(other / "B" / "f", other / "A" / "f")
        (root / "A" / "f").read_bytes()

        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = libc.renameat2
        renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        renameat2.restype = ctypes.c_int
        if renameat2(-100, os.fsencode(root / "A" / "f"), -100, os.fsencode(root / "B" / "f"), 1):
            code = ctypes.get_errno()
            raise OSError(code, os.strerror(code), str(root / "B" / "f"))
        if (other / "B" / "f").read_bytes() != b"cross-mount rename\n":
            raise AssertionError("destination content changed after rename")
        try:
            (root / "A" / "f").stat()
        except FileNotFoundError:
            pass
        else:
            raise AssertionError("source name remains visible after rename")
        print("PASS: independent-mount rename sequence")
    finally:
        shutil.rmtree(root)


if __name__ == "__main__":
    main()
