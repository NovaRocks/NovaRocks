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

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/spark-client.sh"
if (( $# > 1 )) || [[ "${1:-}" == --* ]]; then
    echo "usage: $0 [sql-file]" >&2
    exit 2
fi
spark_fixture_load
sql_file="${1:-${NOVAROCKS_SPARK_V3_SMOKE_SQL:-}}"
spark_fixture_open_input "$sql_file"

# Only the configured generated input uses the smoke namespace marker.
# Other callers retain exactly the bytes of their SQL files.
python3 - "$sql_file" "${NOVAROCKS_SPARK_V3_SMOKE_SQL:-}" <<'PYSMOKE' |
from pathlib import Path
import sys
import uuid

source, configured = sys.argv[1:]
path = Path(source)
if configured and path.resolve() == Path(configured).resolve():
    namespace = "nr_spark_smoke_" + uuid.uuid4().hex
    text = path.read_text()
    marker = "__NOVA_SMOKE_NAMESPACE__"
    if not text.startswith("-- novarocks-generated-shared-spark-v3-smoke-v1\n") or marker not in text:
        raise SystemExit("Generated Spark smoke SQL is missing its namespace template")
    print(text.replace(marker, namespace))
    print(f"DROP TABLE IF EXISTS ice_rest.{namespace}.spark_v3_smoke;")
    print(f"DROP NAMESPACE IF EXISTS ice_rest.{namespace};")
else:
    sys.stdout.buffer.write(path.read_bytes())
PYSMOKE
    "${compose[@]}" exec -T spark /bin/bash -ec 'cat > "$1/query.sql"' spark-input "$spark_fixture_tmp"

"${compose[@]}" exec -T spark /bin/bash -ec '
    executable="${SPARK_SQL_BIN:-$(command -v spark-sql || true)}"
    executable="${executable:-/opt/spark/bin/spark-sql}"
    exec "$executable" --properties-file "$1/spark-defaults.conf" -f "$1/query.sql"
' spark-client "$spark_fixture_tmp"
