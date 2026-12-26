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

set -euo pipefail

: "${JAVA_HOME:?Set JAVA_HOME to a JDK}"
: "${SPARK_HOME:?Set SPARK_HOME to the Spark distribution}"
: "${CELEBORN_HOME:?Set CELEBORN_HOME to the Celeborn distribution}"

here=$(cd "$(dirname "$0")" && pwd)
conf=${CELEBORN_CONF_DIR:-"$CELEBORN_HOME/conf"}/celeborn-defaults.conf
client=("$CELEBORN_HOME"/spark/celeborn-client-spark-3-shaded_2.12-*.jar)
sdk=("$CELEBORN_HOME"/worker-jars/curvine-hadoop-*-client.jar)
if [[ ${#client[@]} != 1 || ! -f ${client[0]} || ${#sdk[@]} != 1 || ! -f ${sdk[0]} ]]; then
    echo "Expected one Spark 3 client in spark/ and one Curvine client in worker-jars/" >&2
    exit 1
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
"$JAVA_HOME/bin/javac" -cp "$SPARK_HOME/jars/*:${client[0]}" -d "$tmp" "$here/CurvineShuffleTest.java"
"$JAVA_HOME/bin/jar" cf "$tmp/test.jar" -C "$tmp" CurvineShuffleTest.class
"$SPARK_HOME/bin/spark-submit" --master 'local[4]' \
    --driver-class-path "${client[0]}:${sdk[0]}" \
    --class CurvineShuffleTest "$tmp/test.jar" "$conf"
