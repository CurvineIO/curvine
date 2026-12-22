#!/bin/bash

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

# Build with make build (including Java). Use the same directory and file sizes for reads.
#   bash build/tests/java-bench.sh fs.write /fs-bench
#   bash build/tests/java-bench.sh fs.read /fs-bench
#   bash build/tests/java-bench.sh fs.pread /fs-bench -bufferSize 12mb
#   bash build/tests/java-bench.sh fs.randomRead /fs-bench -bufferSize 4kb -requests 4096
#   bash build/tests/java-bench.sh fuse.write /curvine-fuse/fs-bench
#   bash build/tests/java-bench.sh fuse.read /curvine-fuse/fs-bench
set -e

home=$(cd "$(dirname "$0")/.." && pwd)
if [[ -f "$home/conf/curvine-env.sh" ]]; then
  source "$home/conf/curvine-env.sh"
  root="$home/../.."
else
  root="$home/.."
  CURVINE_CONF_DIR=${CURVINE_CONF_DIR:-"$root/etc"}
fi

# The published SDK jars exclude io.curvine.bench and its provided dependencies.
sdk=${CURVINE_JAVA_SDK:-"$root/curvine-libsdk/java"}
if [[ ! -f "$sdk/target/classes/io/curvine/bench/CurvineBenchV2.class" ]]; then
  echo "Build the Java SDK and point CURVINE_JAVA_SDK at curvine-libsdk/java" >&2
  exit 1
fi
deps="$sdk/target/bench.classpath"
if [[ ! -s "$deps" || "$sdk/pom.xml" -nt "$deps" ]]; then
  mvn -q -f "$sdk/pom.xml" dependency:build-classpath -Dmdep.outputFile=target/bench.classpath
fi

action=${1:?Usage: java-bench.sh ACTION [DIR] [options]}
shift
dir=/fs-bench
if [[ "$action" == fuse.* ]]; then
  dir=/curvine-fuse/fs-bench
fi
if [[ $# -gt 0 && "$1" != -* ]]; then
  dir=$1
  shift
fi
args=("$@")
if [[ " ${args[*]} " != *" -bufferSize "* ]]; then
  args+=(-bufferSize 128kb)
fi
java_major=$(java -version 2>&1 | awk -F '"' '/version/ {
  split($2, version, /[._-]/)
  print (version[1] == 1 ? version[2] : version[1])
  exit
}')
java_opts=()
if [[ "$java_major" =~ ^[0-9]+$ ]] && (( java_major >= 9 )); then
  java_opts+=(--add-opens=java.base/java.nio=ALL-UNNAMED)
fi
exec java "${java_opts[@]}" -Xms256m -Xmx1g -cp "$sdk/target/classes:$(cat "$deps")" \
  "-Dcurvine.conf.dir=$CURVINE_CONF_DIR" io.curvine.bench.CurvineBenchV2 \
  -action "$action" -dataDir "$dir" "${args[@]}"
