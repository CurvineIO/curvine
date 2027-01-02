#!/usr/bin/env bash

#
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

#
# Kernel NFS export qualification for the FUSE `export_mode` profile (#782).
#
# Brings up a single-node Curvine cluster, mounts the export profile read-only,
# exports one directory through the kernel `nfsd`, and drives the file-handle
# recovery matrix from a real NFSv4.1 client mount. Needs root: `mount -t nfs`,
# `open_by_handle_at` (CAP_DAC_READ_SEARCH) and `rpc.nfsd`.
#
# Usage:
#   sudo build/tests/nfs_export_test.sh                 # full matrix
#   sudo build/tests/nfs_export_test.sh --keep          # keep logs and mounts
#   sudo build/tests/nfs_export_test.sh --skip-subtree  # skip the baseline arm
#
# Environment:
#   CURVINE_BIN_DIR       build output directory (default: <repo>/target/debug)
#   NFS_EXPORT_BASE_DIR   scratch directory (default: /tmp/curvine-nfs-export)
#

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
BASE_DIR="${NFS_EXPORT_BASE_DIR:-/tmp/curvine-nfs-export}"
BIN_DIR="${CURVINE_BIN_DIR:-$PROJECT_DIR/target/debug}"
MOUNT_PATH="$BASE_DIR/mnt"           # export-profile FUSE mount, served by nfsd
WRITER_PATH="$BASE_DIR/mnt-writer"   # second client, read-write, for mutations
NFS_PATH="$BASE_DIR/nfs"             # NFSv4.1 client mount
NFS_PATH2="$BASE_DIR/nfs2"           # second NFSv4.1 client mount
CONF="$BASE_DIR/curvine-cluster.toml"
CONF_SEED="$BASE_DIR/curvine-cluster-seed.toml"
EXPORT_OPTS="ro,sync,no_subtree_check,all_squash,fsid=782"
KEEP=0
RUN_SUBTREE=1
ALLOW_SKIP_NFSD=0

TOTAL=0
PASSED=0
HANDLE_OPENS=0
FAILED=0
FAILED_CASES=()

while [ $# -gt 0 ]; do
    case "$1" in
        --keep) KEEP=1 ;;
        --skip-subtree) RUN_SUBTREE=0 ;;
        --allow-skip-nfsd) ALLOW_SKIP_NFSD=1 ;;
        -h|--help) sed -n '25,45p' "${BASH_SOURCE[0]}"; exit 0 ;;
        *) echo "unknown option: $1" >&2; exit 2 ;;
    esac
    shift
done

log() { printf '[nfs-export] %s\n' "$*"; }

record() { # record <name> <0=pass>
    TOTAL=$((TOTAL + 1))
    if [ "$2" -eq 0 ]; then
        PASSED=$((PASSED + 1))
        echo "PASS $1"
    else
        FAILED=$((FAILED + 1))
        FAILED_CASES+=("$1")
        echo "FAIL $1"
    fi
}

need_root() {
    if [ "$(id -u)" -ne 0 ]; then
        echo "must run as root (nfsd, mount, open_by_handle_at)" >&2
        exit 2
    fi
}

need_tools() {
    local missing=()
    for t in rpc.nfsd exportfs mount.nfs python3; do
        command -v "$t" >/dev/null 2>&1 || missing+=("$t")
    done
    command -v modprobe >/dev/null 2>&1 && modprobe nfsd >/dev/null 2>&1
    if [ ! -d /proc/fs/nfsd ]; then
        echo "SKIP: kernel nfsd is unavailable on this host (no /proc/fs/nfsd)" >&2
        exit 0
    fi
    command -v modprobe >/dev/null 2>&1 && modprobe nfs >/dev/null 2>&1
    if [ "${#missing[@]}" -gt 0 ]; then
        echo "SKIP: missing nfs userspace tools: ${missing[*]}" >&2
        exit 0
    fi
    local b
    for b in curvine-server curvine-fuse; do
        if [ ! -x "$BIN_DIR/$b" ]; then
            echo "missing binary $BIN_DIR/$b (cargo build -p curvine-server -p curvine-fuse)" >&2
            exit 2
        fi
    done
}

write_conf() { # write_conf <path> <export_mode>
    # The moved-name cases wait out a 1s metadata window. The window already
    # follows attr_timeout; stating it keeps those cases meaningful if
    # attr_timeout changes.
    local meta_window=""
    [ "$2" = true ] && meta_window='meta_cache_timeout = "1s"'
    cat > "$1" <<EOF
format_master = true
format_worker = true

[master]
meta_dir = "$BASE_DIR/meta"
log = { level = "info", log_dir = "$BASE_DIR/logs", file_name = "master.log" }

[journal]
journal_addrs = [
    {id = 1, hostname = "127.0.0.1", port = 8996}
]
journal_dir = "$BASE_DIR/journal"

[worker]
weight = 1
dir_reserved = "0"
data_dir = [
    "[SSD]$BASE_DIR/data",
]
log = { level = "info", log_dir = "$BASE_DIR/logs", file_name = "worker.log" }

[fuse]
export_mode = $2
attr_timeout = "1s"
entry_timeout = "1s"
negative_timeout = 0
$meta_window
fuse_opts = ["allow_other"]
log = { level = "debug", log_dir = "$BASE_DIR/logs", file_name = "fuse.log" }

[log]
level = "info"
log_dir = "$BASE_DIR/logs"
file_name = "curvine.log"
EOF
}

port_open() { # port_open <port>
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    (exec 3<>"/dev/tcp/localhost/$1") 2>/dev/null && return 0
    return 1
}

wait_port() { # wait_port <port> <seconds>
    local i
    for i in $(seq 1 $(($2 * 2))); do
        port_open "$1" && return 0
        sleep 0.5
    done
    return 1
}

# The socket opens before the master has the worker in its allocation policy, so
# the first block-allocating write can fail with "No workers available". Wait
# until a real allocation succeeds instead of guessing a delay.
wait_allocatable() { # wait_allocatable <dir> <seconds>
    local i
    for i in $(seq 1 $(($2 * 2))); do
        if head -c 4096 /dev/zero > "$1/.curvine-alloc" 2>/dev/null; then
            rm -f "$1/.curvine-alloc" 2>/dev/null
            return 0
        fi
        sleep 0.5
    done
    return 1
}

wait_readable() { # wait_readable <file> <expected-content> <seconds>
    local i
    for i in $(seq 1 $(($3 * 2))); do
        if [ "$(cat "$1" 2>/dev/null)" = "$2" ]; then
            # The seed writer commits on release, asynchronously. Report any
            # wait, so a slow commit shows up in the log instead of passing
            # unnoticed.
            [ "$i" -gt 1 ] && echo "[nfs-export] $1 became readable after $(( (i - 1) * 500 ))ms"
            return 0
        fi
        sleep 0.5
    done
    echo "[nfs-export] $1 never read back its seeded bytes" >&2
    return 1
}

# Launch detached when setsid exists (a CI step kills the process group), plain
# otherwise. Exported hostnames would override the config, so clear them.
launch() { # launch <log> <binary-args...>
    local log=$1
    shift
    if command -v setsid >/dev/null 2>&1; then
        setsid "$@" >"$log" 2>&1 < /dev/null &
    else
        "$@" >"$log" 2>&1 < /dev/null &
    fi
}

dump_log() { # dump_log <label> <file>
    echo "[nfs-export] $1 did not start; last lines of $2:" >&2
    tail -20 "$2" 2>/dev/null >&2 || echo "(no output)" >&2
}

start_cluster() {
    # The server resolves its own hostname from these and requires it to appear in
    # journal_addrs; an inherited value from the image would abort startup.
    export CURVINE_MASTER_HOSTNAME=127.0.0.1
    export CURVINE_WORKER_HOSTNAME=127.0.0.1
    launch "$BASE_DIR/logs/master.out" \
        "$BIN_DIR/curvine-server" --service master --conf "$CONF"
    if ! wait_port 8995 45; then
        dump_log master "$BASE_DIR/logs/master.out"
        return 1
    fi
    launch "$BASE_DIR/logs/worker.out" \
        "$BIN_DIR/curvine-server" --service worker --conf "$CONF"
    if ! wait_port 8997 45; then
        dump_log worker "$BASE_DIR/logs/worker.out"
        return 1
    fi
    sleep 3
}

mount_fuse() { # mount_fuse <conf> <path>
    launch "$BASE_DIR/logs/fuse-$(basename "$2").out" \
        "$BIN_DIR/curvine-fuse" --conf "$1" --mnt-path "$2"
    local i
    for i in $(seq 1 60); do
        mountpoint -q "$2" && return 0
        sleep 0.5
    done
    return 1
}

unmount_fuse() { # unmount_fuse <path>
    mountpoint -q "$1" && umount "$1" 2>/dev/null
    sleep 1
    return 0
}

# The NFS client caches names and attributes, so a namespace change made by
# another client stays invisible until its cache is dropped. Every assertion
# about a mutation has to force cold client state first.
drop_client_caches() {
    sync
    echo 3 > /proc/sys/vm/drop_caches 2>/dev/null
    sleep 0.5
}

restart_export_mount() { # restart_export_mount
    # nfsd pins the export path, so unexport first: an unmount of a busy path
    # silently keeps the old superblock, and the restart would test nothing.
    exportfs -u "127.0.0.1:$MOUNT_PATH/data" >/dev/null 2>&1
    sleep 1
    unmount_fuse "$MOUNT_PATH"
    pkill -x curvine-fuse >/dev/null 2>&1
    sleep 1
    mount_fuse "$CONF" "$MOUNT_PATH" >/dev/null 2>&1
    exportfs -ra >/dev/null 2>&1
    sleep 1
}

write_exports() { # write_exports <opts>
    echo "$MOUNT_PATH/data 127.0.0.1($1)" > /etc/exports
    exportfs -ra >/dev/null 2>&1
}

# Returns nonzero when the kernel server is not actually serving. `rpc.nfsd` can
# exit 0 with no threads, and nfsd resolves export paths in the mount namespace it
# was handed, which in a container is often not the one holding the FUSE mount.
start_nfsd() {
    rpc.nfsd 8 >/dev/null 2>&1
    local threads
    threads=$(cat /proc/fs/nfsd/threads 2>/dev/null || echo 0)
    if [ "${threads:-0}" -lt 1 ]; then
        echo "[nfs-export] rpc.nfsd started no threads (/proc/fs/nfsd/threads=${threads:-0})" >&2
        return 1
    fi
    return 0
}

nfsd_diagnostics() { # nfsd_diagnostics <mount error>
    echo "[nfs-export] nfsd threads: $(cat /proc/fs/nfsd/threads 2>/dev/null || echo n/a)" >&2
    echo "[nfs-export] exports:" >&2
    exportfs -v 2>&1 | sed 's/^/[nfs-export]   /' >&2
    echo "[nfs-export] client mount said: $1" >&2
}

# The export-profile mount above is the FUSE half and always runs. Everything past
# the client mount needs a host whose kernel server can resolve the mount path;
# without --allow-skip-nfsd that absence is a failure, not a skip.
skip_nfsd_cases() { # skip_nfsd_cases <reason>
    local reason=$1
    if [ "$ALLOW_SKIP_NFSD" -ne 1 ]; then
        record "nfsd exports the mount and a client mounts it" 1
        echo "[nfs-export] $reason" >&2
        echo "[nfs-export] re-run with --allow-skip-nfsd where the host cannot serve an export" >&2
        return 1
    fi
    echo "[nfs-export] SKIP the nfsd cases: $reason" >&2
    echo "[nfs-export] the export-profile mount above still ran; the rest of the matrix"
    echo "[nfs-export] needs a host whose nfsd can resolve the FUSE mount path."
    echo
    echo "nfs-export matrix: $PASSED/$TOTAL passed, nfsd cases skipped ($reason)"
    return 0
}

fh_py() {
    cat <<'PY'
import ctypes, errno, json, os, sys

libc = ctypes.CDLL("libc.so.6", use_errno=True)
AT_FDCWD = -100
MAX_HANDLE_SZ = 128


class FileHandle(ctypes.Structure):
    _fields_ = [("handle_bytes", ctypes.c_uint32), ("handle_type", ctypes.c_int32)]


class MountId(ctypes.Structure):
    _fields_ = [("mount_id", ctypes.c_int)]


def encode(path):
    fh = FileHandle(handle_bytes=MAX_HANDLE_SZ, handle_type=0)
    buf = ctypes.create_string_buffer(ctypes.sizeof(fh) + MAX_HANDLE_SZ)
    ctypes.memmove(buf, ctypes.byref(fh), ctypes.sizeof(fh))
    mid = MountId()
    if libc.name_to_handle_at(AT_FDCWD, path.encode(), buf, ctypes.byref(mid), 0) != 0:
        raise OSError(ctypes.get_errno(), "name_to_handle_at", path)
    got = FileHandle.from_buffer_copy(buf.raw[: ctypes.sizeof(fh)])
    handle = buf.raw[ctypes.sizeof(fh): ctypes.sizeof(fh) + got.handle_bytes]
    return {"handle_type": got.handle_type, "handle": handle.hex()}


def open_handle(mount, rec, nbytes):
    fd_dir = os.open(mount, os.O_RDONLY | os.O_DIRECTORY)
    handle = bytes.fromhex(rec["handle"])
    fh = FileHandle(handle_bytes=len(handle), handle_type=rec["handle_type"])
    buf = ctypes.create_string_buffer(ctypes.sizeof(fh) + len(handle))
    ctypes.memmove(buf, ctypes.byref(fh), ctypes.sizeof(fh))
    ctypes.memmove(ctypes.addressof(buf) + ctypes.sizeof(fh), handle, len(handle))
    fd = libc.open_by_handle_at(fd_dir, buf, os.O_RDONLY)
    if fd < 0:
        err = ctypes.get_errno()
        raise OSError(err, errno.errorcode.get(err, str(err)))
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        return os.read(fd, nbytes)
    finally:
        os.close(fd)


if sys.argv[1] == "encode":
    json.dump(encode(sys.argv[2]), open(sys.argv[3], "w"))
    sys.exit(0)
rec = json.load(open(sys.argv[3]))
try:
    print(open_handle(sys.argv[2], rec, int(sys.argv[4])).decode(errors="replace"), end="")
except OSError as exc:
    print(f"error:{exc}", end="")
    sys.exit(3)
PY
}

# Opens a file to pin its nodeid in the kernel, moves it to a free name from the
# writer mount, then stats the open descriptor once the export profile's 1s attr
# and metadata windows have both lapsed. Prints the pinned size on success; the
# GETATTR has to follow the inode because the remembered path no longer exists.
# Through the export mount the stat reaches the daemon; through an NFS client it
# may be answered from the client's attribute cache instead.
getattr_py() {
    cat <<'GATTRPY'
import os, sys, time

nfs, src, dst = sys.argv[1:4]
fd = os.open(nfs, os.O_RDONLY)
try:
    size = os.fstat(fd).st_size
    if size <= 0:
        print("pinned an empty file: %d" % size, file=sys.stderr)
        sys.exit(1)
    os.rename(src, dst)
    time.sleep(2.0)
    st = os.fstat(fd)
    if st.st_size != size:
        print("size changed: %d -> %d" % (size, st.st_size), file=sys.stderr)
        sys.exit(1)
    print(st.st_size)
finally:
    os.close(fd)
GATTRPY
}

getattr_after_move() { getattr_py > "$BASE_DIR/getattr.py"; python3 "$BASE_DIR/getattr.py" "$@"; }

# Rename onto a warm name (#782 review): a listing caches both names in the
# daemon, then the writer moves the source over the target. Once the metadata
# window lapses, the master lists the target with an inode the dcache still
# holds under the old name, and the lookup preflight must accept it: refusing
# it failed every listing of the directory with EIO.
#
# The source stays open until the listing is done. Without that, nfsd closing
# its last open file on the source sends a GETATTR, the stat fall-through
# proves the inode by id and re-grafts it under the new name, and the listing
# never meets the stale dentry.
warm_rename_case() { # warm_rename_case <dir> <file-prefix> <case-name>
    local dir=$1 prefix=$2 name=$3 pin listing
    ls -l "$dir" >/dev/null 2>&1
    if ! exec {pin}<"$dir/$prefix-src.bin"; then
        record "$name" 1
        return
    fi
    cat "$dir/$prefix-dst.bin" >/dev/null 2>&1
    if mv "$WRITER_PATH/data/$prefix-src.bin" "$WRITER_PATH/data/$prefix-dst.bin" 2>/dev/null; then
        sleep 2
        drop_client_caches
        if listing=$(ls "$dir" 2>"$BASE_DIR/$prefix.err") \
            && printf '%s\n' "$listing" | grep -qx "$prefix-dst.bin" \
            && ! printf '%s\n' "$listing" | grep -qx "$prefix-src.bin" \
            && [ "$(cat "$dir/$prefix-dst.bin" 2>>"$BASE_DIR/$prefix.err")" = "$prefix-src-782" ]; then
            record "$name" 0
        else
            sed 's/^/[nfs-export]   /' "$BASE_DIR/$prefix.err" >&2 2>/dev/null
            record "$name" 1
        fi
    else
        record "$name" 1
    fi
    exec {pin}<&-
}

fh_encode() { fh_py | python3 - encode "$1" "$2"; }
fh_open() {
    echo open >> "$BASE_DIR/handles/opens.log"
    fh_py | python3 - open "$1" "$2" "$3"
}

cleanup() {
    mountpoint -q "$NFS_PATH2" && umount -f "$NFS_PATH2" 2>/dev/null
    mountpoint -q "$NFS_PATH" && umount -f "$NFS_PATH" 2>/dev/null
    mountpoint -q "$WRITER_PATH" && unmount_fuse "$WRITER_PATH"
    if mountpoint -q "$MOUNT_PATH"; then
        exportfs -u "127.0.0.1:$MOUNT_PATH/data" >/dev/null 2>&1
        unmount_fuse "$MOUNT_PATH"
    fi
    pkill -x curvine-fuse >/dev/null 2>&1
    pkill -x curvine-server >/dev/null 2>&1
    if [ "$KEEP" -eq 0 ]; then
        rm -rf "$BASE_DIR"
    else
        log "kept $BASE_DIR"
    fi
}

trap cleanup EXIT

main() {
    need_root
    need_tools
    log "base=$BASE_DIR bin=$BIN_DIR"
    rm -rf "$BASE_DIR"
    mkdir -p "$BASE_DIR"/{meta,journal,data,logs,mnt,mnt-writer,nfs,nfs2,handles}
    write_conf "$CONF" true
    write_conf "$CONF_SEED" false

    pkill -x curvine-server >/dev/null 2>&1
    pkill -x curvine-fuse >/dev/null 2>&1
    sleep 1
    start_cluster && record "cluster starts" 0 || { record "cluster starts" 1; return 1; }

    # Seed through a writable mount: the export profile is read-only by design.
    mount_fuse "$CONF_SEED" "$WRITER_PATH" && record "seed mount" 0 \
        || { record "seed mount" 1; return 1; }
    if ! wait_allocatable "$WRITER_PATH" 60; then
        record "worker is allocatable" 1
        return 1
    fi
    record "worker is allocatable" 0

    mkdir -p "$WRITER_PATH/data/sub"
    if printf 'getattr-782\n' > "$WRITER_PATH/data/getattr.bin" \
        && printf 'getattr-local-782\n' > "$WRITER_PATH/data/getattr-local.bin" \
        && printf 'hello-nfs-782\n' > "$WRITER_PATH/data/a.log" \
        && printf 'warm-src-782\n' > "$WRITER_PATH/data/warm-src.bin" \
        && printf 'warm-dst-782\n' > "$WRITER_PATH/data/warm-dst.bin" \
        && printf 'nfs-warm-src-782\n' > "$WRITER_PATH/data/nfs-warm-src.bin" \
        && printf 'nfs-warm-dst-782\n' > "$WRITER_PATH/data/nfs-warm-dst.bin" \
        && head -c 1048576 /dev/urandom > "$WRITER_PATH/data/mid.bin" \
        && printf 'nested\n' > "$WRITER_PATH/data/sub/c.log" \
        && ln "$WRITER_PATH/data/a.log" "$WRITER_PATH/data/alias.log"; then
        record "seed the dataset" 0
    else
        record "seed the dataset" 1
        return 1
    fi

    # The writer commits on release asynchronously; a mount torn down too early
    # makes the export see empty files.
    sync
    sleep 2

    mount_fuse "$CONF" "$MOUNT_PATH" && record "export-profile mount" 0 \
        || { record "export-profile mount" 1; return 1; }
    mount | grep -q "on $MOUNT_PATH type fuse.curvinefs (ro" \
        && record "export profile mounts read-only" 0 \
        || record "export profile mounts read-only" 1
    # `sync` is not a barrier for the writer's asynchronous commit, and the next
    # cases read the dataset right away. Every later case needs the bytes.
    if wait_readable "$MOUNT_PATH/data/getattr-local.bin" 'getattr-local-782' 30 \
        && wait_readable "$MOUNT_PATH/data/warm-dst.bin" 'warm-dst-782' 30; then
        record "the export reads the seeded dataset" 0
    else
        record "the export reads the seeded dataset" 1
        return 1
    fi

    # Two cases drive the daemon straight through the export mount, so they run
    # even where nfsd cannot serve the export (CI): the daemon answers a GETATTR
    # or a listing the same way whoever sent it. Each holds the file open while
    # it runs and waits out the profile's 1s attr and metadata windows, so the
    # daemon has to ask the master.
    #
    # GETATTR on a pinned file moved to a free name: the cached path is dead, the
    # master answers FileNotFound, and the stat has to fall through to the
    # resolver (`export_stat_falls_through`) instead of reporting ENOENT.
    if [ -n "$(getattr_after_move "$MOUNT_PATH/data/getattr-local.bin" "$WRITER_PATH/data/getattr-local.bin" "$WRITER_PATH/data/getattr-local-moved.bin" 2>"$BASE_DIR/getattr-local.err")" ]; then
        record "a pinned GETATTR follows a file moved to a free name" 0
    else
        sed 's/^/[nfs-export]   /' "$BASE_DIR/getattr-local.err" >&2 2>/dev/null
        record "a pinned GETATTR follows a file moved to a free name" 1
    fi
    warm_rename_case "$MOUNT_PATH/data" warm \
        "a rename onto a warm name lists and serves the moved file"

    command -v systemctl >/dev/null 2>&1 && systemctl start rpcbind >/dev/null 2>&1
    write_exports "$EXPORT_OPTS"
    start_nfsd || { skip_nfsd_cases "the kernel server is not running"; return $?; }
    local mount_err
    if mount_err=$(mount -t nfs -o vers=4.1,proto=tcp 127.0.0.1:"$MOUNT_PATH/data" "$NFS_PATH" 2>&1); then
        record "nfsd exports the mount and a client mounts it" 0
    else
        nfsd_diagnostics "$mount_err"
        skip_nfsd_cases "the kernel server did not serve the export"
        return $?
    fi

    if [ "$(cat "$NFS_PATH/a.log" 2>/dev/null)" = "hello-nfs-782" ]; then
        record "warm read through the export" 0
    else
        record "warm read through the export" 1
    fi

    # A second client mount of the same export: two independent NFS mounts, as a
    # multi-client deployment has. Both must read, and both must stay read-only.
    mount -t nfs -o vers=4.1,proto=tcp "localhost:$MOUNT_PATH/data" "$NFS_PATH2" 2>/dev/null
    if [ "$(cat "$NFS_PATH2/a.log" 2>/dev/null)" = "hello-nfs-782" ]; then
        record "a second NFS client reads the same export" 0
    else
        record "a second NFS client reads the same export" 1
    fi
    if (echo x > "$NFS_PATH2/write-test") 2>/dev/null; then
        record "the second client is read-only too" 1
    else
        record "the second client is read-only too" 0
    fi

    if (echo x > "$NFS_PATH/write-test") 2>/dev/null; then
        record "writes are refused (read-only export)" 1
    else
        record "writes are refused (read-only export)" 0
    fi

    local handles="$BASE_DIR/handles"
    fh_encode "$NFS_PATH/a.log" "$handles/a.json" 2>/dev/null
    [ -s "$handles/a.json" ] && record "name_to_handle_at encodes a handle" 0 \
        || record "name_to_handle_at encodes a handle" 1
    [ "$(fh_open "$NFS_PATH" "$handles/a.json" 64)" = "hello-nfs-782" ] \
        && record "open_by_handle_at reads through nfsd" 0 \
        || record "open_by_handle_at reads through nfsd" 1

    # nodeid is the backend inode id, so a handle outlives the daemon that minted it.
    restart_export_mount
    [ "$(fh_open "$NFS_PATH" "$handles/a.json" 64)" = "hello-nfs-782" ] \
        && record "a saved handle survives a FUSE daemon restart" 0 \
        || record "a saved handle survives a FUSE daemon restart" 1

    # Cross-client rename: the handle keeps naming the inode. The daemon restart
    # above killed the seed writer, which can leave a dead mount table entry.
    mountpoint -q "$WRITER_PATH" && umount -l "$WRITER_PATH" 2>/dev/null
    mount_fuse "$CONF_SEED" "$WRITER_PATH" >/dev/null 2>&1
    wait_allocatable "$WRITER_PATH" 30 >/dev/null 2>&1
    fh_encode "$NFS_PATH/mid.bin" "$handles/mid.json" 2>/dev/null
    mv "$WRITER_PATH/data/a.log" "$WRITER_PATH/data/renamed.log" 2>/dev/null
    drop_client_caches
    if [ ! -e "$NFS_PATH/a.log" ] \
        && [ "$(cat "$NFS_PATH/renamed.log" 2>/dev/null)" = "hello-nfs-782" ]; then
        record "cross-client rename is visible and serves the moved file" 0
    else
        record "cross-client rename is visible and serves the moved file" 1
    fi
    [ "$(fh_open "$NFS_PATH" "$handles/a.json" 64)" = "hello-nfs-782" ] \
        && record "the pre-rename handle still reads the original bytes" 0 \
        || record "the pre-rename handle still reads the original bytes" 1

    # A move to a name nobody else holds: the kernel still holds the pre-move
    # nodeid, so a stat on that pinned descriptor has to answer with the file's
    # attributes instead of failing on the name it used to have. This is the
    # promise through a real NFS client, not the discriminator: the client can
    # answer the stat from its own attribute cache without reaching the daemon.
    # The pinned GETATTR case on the export mount above is the one that fails
    # without the fall-through.
    if [ -n "$(getattr_after_move "$NFS_PATH/getattr.bin" "$WRITER_PATH/data/getattr.bin" "$WRITER_PATH/data/getattr-moved.bin" 2>"$BASE_DIR/getattr.err")" ] \
        && [ "$(cat "$NFS_PATH/getattr-moved.bin" 2>/dev/null)" = "getattr-782" ]; then
        record "a GETATTR follows a handle moved to a free name" 0
    else
        sed 's/^/[nfs-export]   /' "$BASE_DIR/getattr.err" >&2 2>/dev/null
        record "a GETATTR follows a handle moved to a free name" 1
    fi

    # The same rename onto a warm name, listed through nfsd. The descriptor
    # opened through the client keeps nfsd's file on the source open until the
    # listing is done.
    warm_rename_case "$NFS_PATH" nfs-warm \
        "a rename onto a warm name lists and serves the moved file through nfsd"

    # Replacement at the same name: the old handle must not follow it.
    if printf 'replacement-object\n' > "$WRITER_PATH/data/newfile" 2>/dev/null \
        && mv "$WRITER_PATH/data/newfile" "$WRITER_PATH/data/mid.bin" 2>/dev/null; then
        drop_client_caches
        [ "$(head -c 18 "$NFS_PATH/mid.bin" 2>/dev/null)" = "replacement-object" ] \
            && record "the replaced name serves the replacement" 0 \
            || record "the replaced name serves the replacement" 1
        case "$(fh_open "$NFS_PATH" "$handles/mid.json" 64)" in
            error:*ESTALE*) record "a replaced object's handle is stale" 0 ;;
            *) record "a replaced object's handle is stale" 1 ;;
        esac
    else
        record "the replaced name serves the replacement" 1
        record "a replaced object's handle is stale" 1
    fi

    # Surviving hard link after its canonical name is unlinked.
    fh_encode "$NFS_PATH/alias.log" "$handles/alias.json" 2>/dev/null
    rm -f "$WRITER_PATH/data/renamed.log" 2>/dev/null
    drop_client_caches
    [ "$(cat "$NFS_PATH/alias.log" 2>/dev/null)" = "hello-nfs-782" ] \
        && record "a surviving hard link still serves its bytes" 0 \
        || record "a surviving hard link still serves its bytes" 1

    # Cold daemon: the resolver has to name the inode through its surviving alias.
    restart_export_mount
    [ "$(fh_open "$NFS_PATH" "$handles/alias.json" 64)" = "hello-nfs-782" ] \
        && record "a cold daemon names the inode through its surviving alias" 0 \
        || record "a cold daemon names the inode through its surviving alias" 1

    if [ "$RUN_SUBTREE" -eq 1 ]; then
        write_exports "ro,sync,subtree_check,all_squash,fsid=782"
        sleep 1
        [ "$(cat "$NFS_PATH/alias.log" 2>/dev/null)" = "hello-nfs-782" ] \
            && record "subtree_check baseline still serves reads" 0 \
            || record "subtree_check baseline still serves reads" 1
        write_exports "$EXPORT_OPTS"
        sleep 1
    fi

    # Instrumentation summary: ResolveInode RPCs the daemon issued versus the
    # handle opens that had to go cold. The bounded resolution cache exists to
    # keep this ratio below one per open; the unit tests pin the accounting, this
    # line reports what the kernel path actually did.
    local resolves opens
    resolves=$(grep -c "cmd=ResolveInode" "$BASE_DIR/logs/audit.log" 2>/dev/null || true)
    opens=$(wc -l < "$BASE_DIR/handles/opens.log" 2>/dev/null || echo 0)
    echo "[nfs-export] ResolveInode RPCs during the run: ${resolves:-0} for ${opens:-0} handle opens"

    echo
    echo "nfs-export matrix: $PASSED/$TOTAL passed"
    if [ "$FAILED" -ne 0 ]; then
        printf 'failed: %s\n' "${FAILED_CASES[*]}" >&2
        return 1
    fi
    return 0
}

main
