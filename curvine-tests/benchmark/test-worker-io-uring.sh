#!/usr/bin/env bash
set -euo pipefail

# Probe kernel access independently of Curvine. Once setup succeeds, any
# failure in the worker's own probe, fallback or data path must fail the tests.
scratch=$(mktemp -d)
probe=$scratch/probe
trap 'rm -rf -- "$scratch"' EXIT
cc -x c -o "$probe" - <<'C'
#include <errno.h>
#include <linux/io_uring.h>
#include <stdio.h>
#include <sys/syscall.h>
#include <unistd.h>

int main(void) {
    struct io_uring_params params = {0};
    int fd = syscall(SYS_io_uring_setup, 2, &params);
    if (fd >= 0) {
        close(fd);
        return 0;
    }
    int error = errno;
    perror("io_uring_setup");
    return (error == EPERM || error == EACCES || error == ENOSYS) ? 77 : 1;
}
C

# Cargo reports success for a filter that matches zero tests.
real_tests() {
    local minimum=$1
    shift
    cargo test --locked "$@" -- --ignored --test-threads=1 | tee "$scratch/tests"
    awk -v min="$minimum" '/^test result: ok\./ && $4 >= min && $5 == "passed;" { ran = 1 } END { exit !ran }' "$scratch/tests" || {
        echo "::error::Expected at least $minimum real io_uring tests to pass."
        return 1
    }
}

record_summary() {
    if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
        printf '%s\n' "$1" >> "$GITHUB_STEP_SUMMARY"
    fi
}

if "$probe"; then
    real_tests 4 "$@" -p curvine-server --test worker_test real_io_uring::
    real_tests 1 "$@" -p curvine-worker --lib real_owned_read_dispatch_preserves_cursor_and_blocking_seek
    real_tests 3 "$@" -p curvine-storage-local --lib real_
    real_tests 2 "$@" -p curvine-worker --lib block_store::tests::real_staged_session_
    real_tests 2 "$@" -p curvine-worker --lib block_store::tests::remote_ring_
    record_summary "**Passed** real io_uring worker, storage, and staged-write tests."
else
    status=$?
    if [[ $status != 77 ]]; then exit "$status"; fi
    echo "::warning::Skipping real io_uring worker tests because kernel setup is unavailable on this runner."
    record_summary "**Skipped** real io_uring worker tests. Kernel setup returned EPERM, EACCES, or ENOSYS."
fi
