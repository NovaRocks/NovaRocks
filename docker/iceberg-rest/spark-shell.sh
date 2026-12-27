#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Run a Scala script against the same fixture catalog as spark-sql.sh.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/spark-client.sh"
if (( $# != 1 )) || [[ "$1" == --* ]]; then
    echo "usage: $0 <scala-file>" >&2
    exit 2
fi
spark_fixture_load
spark_fixture_open_input "$1"
"${compose[@]}" exec -T spark /bin/bash -ec 'cat > "$1/query.scala"' spark-input "$spark_fixture_tmp" < "$1"
"${compose[@]}" exec -T spark /bin/bash -ec '
    executable="${SPARK_SHELL_BIN:-$(command -v spark-shell || true)}"
    executable="${executable:-/opt/spark/bin/spark-shell}"
    # Iceberg reads delete files on four threads per core and its S3 client pools
    # 50 connections, so a large host times out waiting for one.
    export ICEBERG_WORKER_DELETE_NUM_THREADS=16
    printf ":quit\n" | "$executable" --properties-file "$1/spark-defaults.conf" -i "$1/query.scala"
' spark-client "$spark_fixture_tmp"
