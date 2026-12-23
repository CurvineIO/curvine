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

# The -p java packaging path in build.sh must ship only the jars and native
# library built from the current tree.
#
# `mvn package` leaves jars from previous project versions in target/, and
# build.sh copied them with the version-agnostic `curvine-hadoop-*.jar` glob,
# so a build after a version bump put both old and new jars into
# build/dist/lib. java/native/ had the same problem: pom.xml packages every
# file in it, so a library from another platform stayed in the jars. This test
# stubs cargo/mvn in a throwaway checkout and checks the packaged output.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

unset BUILD_VERSION

FIXTURE="$WORK/curvine"
STUB_BIN="$WORK/bin"
mkdir -p "$FIXTURE/build/bin" "$FIXTURE/build/systemd" "$FIXTURE/build/tests" \
  "$FIXTURE/etc" "$FIXTURE/curvine-libsdk/java/target" \
  "$FIXTURE/curvine-libsdk/java/native" "$STUB_BIN"

cp "$ROOT/build/build.sh" "$ROOT/build/version.sh" "$FIXTURE/build/"

cat > "$FIXTURE/Cargo.toml" <<'EOF'
[workspace.package]
version = "0.6.1-alpha"
EOF

cat > "$FIXTURE/curvine-libsdk/java/pom.xml" <<'EOF'
<project>
    <modelVersion>4.0.0</modelVersion>
    <groupId>io.curvine</groupId>
    <artifactId>curvine-hadoop</artifactId>
    <version>0.6.1-alpha</version>
</project>
EOF

# build.sh copies these trees into build/dist before the java step.
printf 'conf\n' > "$FIXTURE/etc/dummy.conf"
printf '#!/bin/sh\nexit 0\n' > "$FIXTURE/build/bin/dummy.sh"
printf 'unit\n' > "$FIXTURE/build/systemd/dummy.service"
printf 'test\n' > "$FIXTURE/build/tests/dummy.txt"

# Stale artifacts from an earlier build: jars of the old project version and a
# native library for another platform.
: > "$FIXTURE/curvine-libsdk/java/target/curvine-hadoop-0.2.2.jar"
: > "$FIXTURE/curvine-libsdk/java/target/curvine-hadoop-0.2.2-shade.jar"
: > "$FIXTURE/curvine-libsdk/java/target/curvine-hadoop-0.2.2-client.jar"
: > "$FIXTURE/curvine-libsdk/java/native/libcurvine_libsdk_centos7_x86_64.so"

# cargo stub: produce the JNI library build.sh copies into java/native/.
cat > "$STUB_BIN/cargo" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
mkdir -p target/release
: > target/release/libcurvine_libsdk.so
EOF

# mvn stub: like Maven, `package` keeps existing target/ contents and only
# `clean` removes them.
cat > "$STUB_BIN/mvn" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
clean=0
for arg in "$@"; do
  if [ "$arg" = "clean" ]; then
    clean=1
  fi
done
if [ "$clean" = 1 ]; then
  rm -rf target
fi
version="$(awk '
  /<artifactId>/ { if (!seen) { seen = 1; line = NR } }
  seen && !done && NR > line && /<version>[^<]*<\/version>/ {
    s = $0
    sub(/.*<version>/, "", s)
    sub(/<\/version>.*/, "", s)
    print s
    exit
  }
' pom.xml)"
mkdir -p target
for classifier in "" "-shade" "-client"; do
  : > "target/curvine-hadoop-${version}${classifier}.jar"
done
EOF
chmod +x "$STUB_BIN/cargo" "$STUB_BIN/mvn"

( cd "$FIXTURE" && PATH="$STUB_BIN:$PATH" bash build/build.sh -p java --skip-python-sdk ) \
  > "$WORK/build.log" 2>&1 || {
    cat "$WORK/build.log" >&2
    fail "build.sh -p java failed"
  }

dist_lib="$FIXTURE/build/dist/lib"
actual="$(ls "$dist_lib" | sort)"
expected="$(printf '%s\n' \
  curvine-hadoop-0.6.1-alpha-client.jar \
  curvine-hadoop-0.6.1-alpha-shade.jar \
  curvine-hadoop-0.6.1-alpha.jar | sort)"
if [ "$actual" != "$expected" ]; then
  fail "dist/lib must only hold the jars built by this run, got: $(printf '%s' "$actual" | tr '\n' ' ')"
fi

native_dir="$FIXTURE/curvine-libsdk/java/native"
actual_native="$(ls "$native_dir")"
case "$actual_native" in
  libcurvine_libsdk_*.so) ;;
  *) fail "java/native must only hold the library built by this run, got: $actual_native" ;;
esac
if [ "$(printf '%s\n' "$actual_native" | wc -l | tr -d ' ')" -ne 1 ]; then
  fail "java/native must only hold one library, got: $(printf '%s' "$actual_native" | tr '\n' ' ')"
fi

echo "java sdk packaging: ok"
