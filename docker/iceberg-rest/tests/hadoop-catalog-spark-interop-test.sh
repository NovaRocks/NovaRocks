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

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
fixture_dir=$(cd "$script_dir/.." && pwd)
repo_root=$(cd "$fixture_dir/../.." && pwd)

# Bind before reading paths; an old current pointer is not this request's result.
publication="$("$fixture_dir/up.sh" | python3 -c 'import json, sys; print(json.load(sys.stdin)["published_dir"])')"
source "$publication/env.sh"

# Preserve the original run owner and cumulative deadline across every helper.
owns_fixture_run=false
[[ "${NOVA_FIXTURE_RUN_CONTEXT:-null}" == null ]] && owns_fixture_run=true
NOVA_FIXTURE_RUN_CONTEXT="$(python3 "$fixture_dir/fixture_run.py" context --env-file "$publication/env.sh")"
export NOVA_FIXTURE_RUN_CONTEXT
NOVA_FIXTURE_RUN_STORAGE="$(python3 "$fixture_dir/fixture_run.py" storage --env-file "$publication/env.sh")"
export NOVA_FIXTURE_RUN_STORAGE
export NOVA_ENV_REST_ENV_FILE="$publication/env.sh"
run_token="$(date +%s)_$$"
warehouse_base="${NOVAROCKS_ICEBERG_TEST_WAREHOUSE%/}"
warehouse="${warehouse_base}/hadoop-spark-interop-${run_token}"
if [[ "$NOVA_FIXTURE_RUN_CONTEXT" != null ]]; then
    warehouse="$(python3 -c 'import json,sys;print(json.loads(sys.argv[1])["identity"]["scope_root"]+"/hadoop")' "$NOVA_FIXTURE_RUN_CONTEXT")"
fi
warehouse="${warehouse/s3:\/\//s3a:\/\/}"
catalog="nr_hadoop_interop_${run_token}"
namespace="interop_${run_token}"
spark_table="spark_created"
novarocks_table="novarocks_created"
# Keep all inputs, process receipts, failure logs, and cleanup outcomes. Local
# evidence is never removed by EXIT, including when fixture cleanup succeeds.
tmp_dir=$(mktemp -d "$NOVA_ENV_RUNTIME_DIR/hadoop-catalog-spark-interop.XXXXXX")
artifact="$tmp_dir/interop.log"
server_log="$tmp_dir/novarocks.log"
server_stop_file="$tmp_dir/server.stop"
server_receipt="$tmp_dir/server.process.json"
server_owner_pid=""
process_owner="$script_dir/hadoop-catalog-spark-interop-owner.py"
printf '%s\n' "$NOVA_FIXTURE_RUN_CONTEXT" > "$tmp_dir/run-context.json"
printf '%s\n' "$NOVA_FIXTURE_RUN_STORAGE" > "$tmp_dir/run-storage.json"

cleanup() {
    local primary=$? settle=0 cleanup_status=0 owner_status=0
    trap - EXIT INT TERM
    if [[ -n "$server_owner_pid" ]]; then
        # Only the child owner may signal its still-owned Server process group.
        # A request file remains harmless after that exact child has exited.
        : > "$server_stop_file"
        wait "$server_owner_pid" || owner_status=$?
        printf '%s\n' "$owner_status" > "$tmp_dir/server-owner.exit"
        if (( primary == 0 && owner_status != 0 )); then
            primary=$owner_status
        fi
    fi
    python3 "$process_owner" check --directory "$tmp_dir" > "$tmp_dir/writer-exit.log" 2>&1 || settle=$?
    if (( settle != 0 )); then
        printf '%s\n' 'WriterCleanupBlocked: run retained; cleanup was not dispatched' > "$tmp_dir/cleanup.log"
        cleanup_status=1
    elif [[ "$owns_fixture_run" != true ]]; then
        printf '%s\n' 'cleanup=deferred owner=inherited-original-run' > "$tmp_dir/cleanup.log"
    elif [[ "$NOVA_FIXTURE_RUN_CONTEXT" == null ]]; then
        printf '%s\n' 'cleanup=skipped reason=private-publication' > "$tmp_dir/cleanup.log"
    else
        NOVA_FIXTURE_CLEANUP_MODE=true python3 "$fixture_dir/fixture_run.py" cleanup-run \
            --env-file "$publication/env.sh" > "$tmp_dir/cleanup.log" 2>&1 || cleanup_status=$?
    fi
    printf '%s\n' "$primary" > "$tmp_dir/primary.exit"
    printf '%s\n' "$cleanup_status" > "$tmp_dir/cleanup.exit"
    printf 'primary_exit=%s cleanup_exit=%s artifact_dir=%s\n' "$primary" "$cleanup_status" "$tmp_dir" >&2
    (( primary == 0 )) || exit "$primary"
    exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
python3 "$fixture_dir/fixture_run.py" sweep-start --env-file "$publication/env.sh" \
    > "$tmp_dir/startup-sweep.json" 2> "$tmp_dir/startup-sweep.stderr"

compose=(
    python3 "$fixture_dir/fixture_run.py" compose --env-file "$publication/env.sh" --
    --env-file "$NOVA_ENV_COMPOSE_ENV"
    -p "$NOVA_ENV_COMPOSE_PROJECT"
    -f "$NOVA_ENV_COMPOSE_FILE"
)

case "$warehouse" in
    s3a://*/*)
        bucket_and_prefix=${warehouse#s3a://}
        bucket=${bucket_and_prefix%%/*}
        prefix=${bucket_and_prefix#*/}
        ;;
    *)
        echo "Spark HadoopCatalog interop requires an s3a warehouse, got: $warehouse" >&2
        exit 1
        ;;
esac

spark_v1_object="$bucket/$prefix/$namespace/$spark_table/metadata/v1.metadata.json"
novarocks_v1_object="$bucket/$prefix/$namespace/$novarocks_table/metadata/v1.metadata.json"
novarocks_hint_object="$bucket/$prefix/$namespace/$novarocks_table/metadata/version-hint.text"

log() {
    printf '%s\n' "$*" | tee -a "$artifact"
}

fail() {
    log "FAIL: $*"
    exit 1
}

mc_run() {
    local command=$1
    "${compose[@]}" run --rm --no-deps --entrypoint /bin/sh mc -c \
        "/usr/bin/mc alias set interop http://minio:9000 '$MINIO_ROOT_USER' '$MINIO_ROOT_PASSWORD' >/dev/null && $command"
}

mc_cat() {
    local object=$1
    mc_run "/usr/bin/mc cat 'interop/$object'"
}

mc_remove() {
    local object=$1
    mc_run "/usr/bin/mc rm 'interop/$object' >/dev/null"
}

metadata_field() {
    local field=$1
    python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$field"
}

metadata_digest() {
    shasum -a 256 | awk '{print $1}'
}

run_spark() {
    local helper=$1 input=$2 invocation output status=0
    invocation=$(mktemp "$tmp_dir/spark-invocation.XXXXXX")
    output="$invocation.log"
    NOVAROCKS_SPARK_EXTRA_DEFAULTS="$tmp_dir/spark-hadoop-defaults.conf" \
        python3 "$process_owner" run --kind spark --env-file "$publication/env.sh" \
        --receipt "$invocation.process.json" --log "$output" -- \
        "$fixture_dir/$helper" "$input" > "$output" 2>&1 || status=$?
    cat "$output"
    return "$status"
}

spark_sql() { run_spark spark-sql.sh "$1"; }
spark_shell() { run_spark spark-shell.sh "$1"; }

trino_exec() {
    local mode=$1 sql=$2 timeout query_bin
    timeout=$(python3 "$fixture_dir/fixture_run.py" remaining --env-file "$publication/env.sh") || return $?
    query_bin=$(python3 "$repo_root/tools/ci/cargo-artifacts.py" verify "$receipt" novarocks-trino-query) || return $?
    python3 "$fixture_dir/fixture_run.py" command --env-file "$publication/env.sh" -- "$query_bin" \
        --host 127.0.0.1 --port "$NOVA_ENV_TRINO_PORT" --user root \
        --time-zone UTC --timeout-secs "$timeout" --mode "$mode" --sql "$sql"
}

cat > "$tmp_dir/spark-hadoop-defaults.conf" <<EOF
spark.sql.catalog.nr_hadoop org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.nr_hadoop.type hadoop
spark.sql.catalog.nr_hadoop.warehouse $warehouse
spark.sql.catalog.nr_hadoop.io-impl org.apache.iceberg.hadoop.HadoopFileIO
EOF

cat > "$tmp_dir/spark-create.sql" <<EOF
CREATE NAMESPACE IF NOT EXISTS nr_hadoop.$namespace;
CREATE TABLE nr_hadoop.$namespace.$spark_table (
  id BIGINT,
  payload STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2');
SELECT COUNT(*) AS row_count FROM nr_hadoop.$namespace.$spark_table;
EOF

: > "$artifact"
log "warehouse=$warehouse"
log "spark_version=$NOVA_ENV_SPARK_VERSION iceberg_version=$NOVA_ENV_ICEBERG_VERSION"
log "phase=spark-create"
spark_sql "$tmp_dir/spark-create.sql" 2>&1 | tee -a "$artifact"

spark_metadata=$(mc_cat "$spark_v1_object")
spark_uuid=$(printf '%s' "$spark_metadata" | metadata_field table-uuid)
spark_location=$(printf '%s' "$spark_metadata" | metadata_field location)
spark_digest=$(printf '%s' "$spark_metadata" | metadata_digest)
[[ "$spark_location" == "$warehouse/$namespace/$spark_table" ]] || \
    fail "Spark metadata location mismatch: $spark_location"
log "spark_created_uuid=$spark_uuid"
log "spark_created_location=$spark_location"
log "spark_created_v1_sha256=$spark_digest"

log "phase=novarocks-start"
cd "$repo_root"
receipt="${NOVA_CI_ARTIFACT_RECEIPT:-$tmp_dir/artifacts.json}"
if [[ -z "${NOVA_CI_ARTIFACT_RECEIPT:-}" ]]; then
    python3 "$fixture_dir/fixture_run.py" command --env-file "$publication/env.sh" -- \
        "$repo_root/tools/ci/dev-test.sh" prepare "$receipt" > "$tmp_dir/build.log" 2>&1 || {
            cat "$tmp_dir/build.log" | tee -a "$artifact"
            fail "canonical workspace preparation failed"
        }
fi
NOVAROCKS_BIN="$(python3 "$repo_root/tools/ci/cargo-artifacts.py" verify "$receipt" novarocks)"
export NOVAROCKS_BIN
python3 "$repo_root/tools/ci/cargo-artifacts.py" verify "$receipt" novarocks-trino-query > "$tmp_dir/trino-query.path"
printf '%s\n' "$receipt" > "$tmp_dir/artifact-receipt.path"
cp "$receipt" "$tmp_dir/artifacts-used.json"
python3 "$fixture_dir/fixture_run.py" command --env-file "$publication/env.sh" -- \
    "$NOVAROCKS_BIN" --build-info > "$tmp_dir/server-build-info.json"
python3 - "$tmp_dir" "$catalog" "$warehouse" "$AWS_S3_ENDPOINT" "$NOVAROCKS_FE_CONFIG" "$NOVAROCKS_BE_CONFIG" <<'PY'
import re
import sys
import tomllib
from pathlib import Path

root, catalog, warehouse, endpoint, fe, be = sys.argv[1:]
if re.fullmatch(r"[a-z0-9_]+", catalog) is None:
    raise SystemExit("invalid private catalog fixture name")
for role, source in (("fe", fe), ("be", be)):
    original = Path(source).read_text()
    expected = tomllib.loads(original)
    if expected.get("cluster", {}).get("role") != role or "catalog" in expected:
        raise SystemExit("unexpected base fixture role config")
    expected.get("connector", {}).pop("credentials", None)
    if expected.get("connector") == {}:
        del expected["connector"]
    expected.pop("catalog_source", None)
    lines = []
    skip = False
    for line in original.splitlines(keepends=True):
        if line.lstrip().startswith("["):
            skip = line.strip() in ("[[connector.credentials]]", "[catalog_source]")
        if not skip:
            lines.append(line)
    settings = "".join(lines) + '\n[catalog]\nmanagement = "static"\n'
    expected["catalog"] = {"management": "static"}
    if tomllib.loads(settings) != expected:
        raise SystemExit("role rendering changed unrelated fixture settings")
    role_root = Path(root) / role
    catalogs = role_root / "novarocks" / "catalog"
    catalogs.mkdir(parents=True)
    (role_root / f"{role}.toml").write_text(settings)
    (catalogs / f"{catalog}.properties").write_text(
        "connector.name=iceberg\n"
        "iceberg.catalog.type=hadoop\n"
        f"iceberg.catalog.warehouse={warehouse}\n"
        "fs.s3.enabled=true\n"
        f"s3.endpoint={endpoint}\n"
        "s3.region=us-east-1\n"
        "s3.path-style-access=true\n"
        "s3.aws-access-key=${ENV:AWS_S3_ACCESS_KEY_ID}\n"
        "s3.aws-secret-key=${ENV:AWS_S3_SECRET_ACCESS_KEY}\n"
    )
PY
NO_PROXY=127.0.0.1,localhost python3 "$process_owner" run --kind server \
    --env-file "$publication/env.sh" --receipt "$server_receipt" --stop-file "$server_stop_file" -- \
    "$NOVAROCKS_BIN" standalone --role all-in-one \
    --fe-config "$tmp_dir/fe/fe.toml" --be-config "$tmp_dir/be/be.toml" > "$server_log" 2>&1 &
server_owner_pid=$!
# A BE ready line does not prove that the FE HTTP listener is serving.
fe_ready_marker="^NOVAROCKS_READY role=fe trino_port=${NOVA_ENV_TRINO_PORT} pid=[0-9]+$"
for _ in $(seq 1 60); do
    if grep -Eq "$fe_ready_marker" "$server_log"; then
        break
    fi
    if ! kill -0 "$server_owner_pid" >/dev/null 2>&1; then
        tail -40 "$server_log" | tee -a "$artifact"
        fail "NovaRocks exited before readiness"
    fi
    python3 "$fixture_dir/fixture_run.py" remaining --env-file "$publication/env.sh" >/dev/null
    sleep 1
done
grep -Eq "$fe_ready_marker" "$server_log" || fail "timed out waiting for NovaRocks readiness"
grep -E "$fe_ready_marker" "$server_log" | tee -a "$artifact"

log "phase=novarocks-load-spark-table"
# Iceberg's HadoopCatalog has no durable namespace object. NovaRocks uses its
# own namespace marker for SQL admission, so install that marker before testing
# table-protocol interoperability over Spark's already-created table.
trino_exec no-rows "CREATE SCHEMA IF NOT EXISTS $catalog.$namespace;"
spark_rows=$(trino_exec scalar-integer "SELECT COUNT(*) FROM $catalog.$namespace.$spark_table;")
[[ "$spark_rows" == "0" ]] || fail "NovaRocks returned unexpected Spark table row count: $spark_rows"
trino_exec no-rows "CREATE TABLE IF NOT EXISTS $catalog.$namespace.$spark_table (id BIGINT, payload VARCHAR);"

if trino_exec no-rows "CREATE TABLE $catalog.$namespace.$spark_table (id BIGINT, payload VARCHAR);" \
    >"$tmp_dir/novarocks-strict.out" 2>"$tmp_dir/novarocks-strict.error.json"; then
    fail "NovaRocks strict CREATE unexpectedly replaced the Spark table"
fi
python3 "$script_dir/hadoop-catalog-trino-query.py" already-exists "$tmp_dir/novarocks-strict.error.json" || {
    cat "$tmp_dir/novarocks-strict.error.json" | tee -a "$artifact"
    fail "NovaRocks strict CREATE did not return typed ALREADY_EXISTS/12/USER_ERROR with joined cleanup"
}

spark_metadata_after_novarocks=$(mc_cat "$spark_v1_object")
spark_digest_after_novarocks=$(printf '%s' "$spark_metadata_after_novarocks" | metadata_digest)
[[ "$spark_digest_after_novarocks" == "$spark_digest" ]] || \
    fail "NovaRocks strict/no-op handling changed Spark v1 metadata"
log "novarocks_spark_table_rows=$spark_rows"
log "novarocks_strict_outcome=AlreadyExists"
log "novarocks_noop_outcome=success"

log "phase=novarocks-create"
trino_exec no-rows "CREATE TABLE $catalog.$namespace.$novarocks_table (id BIGINT, payload VARCHAR);"
novarocks_metadata=$(mc_cat "$novarocks_v1_object")
novarocks_uuid=$(printf '%s' "$novarocks_metadata" | metadata_field table-uuid)
novarocks_location=$(printf '%s' "$novarocks_metadata" | metadata_field location)
novarocks_digest=$(printf '%s' "$novarocks_metadata" | metadata_digest)
[[ "$novarocks_location" == "$warehouse/$namespace/$novarocks_table" ]] || \
    fail "NovaRocks metadata location mismatch: $novarocks_location"
log "novarocks_created_uuid=$novarocks_uuid"
log "novarocks_created_location=$novarocks_location"
log "novarocks_created_v1_sha256=$novarocks_digest"

spark_identity_sentinel="IRU_6C_SPARK_IDENTITY_OK_${run_token}"
cat > "$tmp_dir/spark-load.scala" <<EOF
{
import org.apache.iceberg.spark.Spark3Util

val sparkCreated = Spark3Util.loadIcebergTable(spark, "nr_hadoop.$namespace.$spark_table")
require(sparkCreated.uuid().toString == "$spark_uuid", "Spark-created UUID changed")
require(sparkCreated.location() == "$spark_location", "Spark-created location changed")
println("SPARK_TABLE_FACTS table=$spark_table uuid=" + sparkCreated.uuid() + " location=" + sparkCreated.location())

val novarocksCreated = Spark3Util.loadIcebergTable(spark, "nr_hadoop.$namespace.$novarocks_table")
require(novarocksCreated.uuid().toString == "$novarocks_uuid", "NovaRocks-created UUID mismatch")
require(novarocksCreated.location() == "$novarocks_location", "NovaRocks-created location mismatch")
println("SPARK_TABLE_FACTS table=$novarocks_table uuid=" + novarocksCreated.uuid() + " location=" + novarocksCreated.location())
println("$spark_identity_sentinel")
}
EOF

log "phase=spark-load-novarocks-table"
spark_shell "$tmp_dir/spark-load.scala" 2>&1 | tee -a "$artifact" "$tmp_dir/spark-load.out"
grep -Fxq "$spark_identity_sentinel" "$tmp_dir/spark-load.out" || \
    fail "Spark identity assertions did not reach their completion marker"

log "phase=spark-no-hint-overwrite-probe"
mc_remove "$novarocks_hint_object"
cat > "$tmp_dir/spark-strict-create.sql" <<EOF
CREATE TABLE nr_hadoop.$namespace.$novarocks_table (
  id BIGINT,
  payload STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2');
EOF
if spark_sql "$tmp_dir/spark-strict-create.sql" >"$tmp_dir/spark-strict.out" 2>&1; then
    fail "Spark strict CREATE unexpectedly replaced a NovaRocks v1 without version-hint.text"
fi
tail -80 "$tmp_dir/spark-strict.out" | tee -a "$artifact"

novarocks_metadata_after_spark=$(mc_cat "$novarocks_v1_object")
novarocks_digest_after_spark=$(printf '%s' "$novarocks_metadata_after_spark" | metadata_digest)
novarocks_uuid_after_spark=$(printf '%s' "$novarocks_metadata_after_spark" | metadata_field table-uuid)
[[ "$novarocks_digest_after_spark" == "$novarocks_digest" ]] || \
    fail "Spark strict CREATE overwrote NovaRocks v1 metadata after version-hint removal"
[[ "$novarocks_uuid_after_spark" == "$novarocks_uuid" ]] || \
    fail "Spark strict CREATE changed NovaRocks table UUID after version-hint removal"

log "spark_no_hint_strict_outcome=failed_without_overwrite"
log "spark_no_hint_v1_sha256=$novarocks_digest_after_spark"
log "interop_assertions=passed; writer exit and run cleanup are recorded by the original owner"
log "artifact=$artifact"
