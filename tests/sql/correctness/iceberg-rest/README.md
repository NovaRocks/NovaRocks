<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Iceberg REST SQL Suite

Focused end-to-end coverage for the Iceberg REST protocol. NovaRocks writes
and reads the same catalog to check namespace and table DDL, data commits and
catalog-visible rows. The [compatibility suite](../iceberg-compatibility/)
covers cross-engine reads and writes.

## What this covers

| Case | What |
| --- | --- |
| `iceberg-ddl/iceberg_rest_namespace_ddl` | REST namespace API: CREATE/DROP DATABASE, IF (NOT) EXISTS, error path |
| `iceberg-ddl/iceberg_rest_table_ddl` | createTable / dropTable commit, partitioned table, CREATE TABLE IF NOT EXISTS no-op |
| `iceberg_rest_insert_select` | appendData / overwrite commit (INSERT VALUES / SELECT / OVERWRITE) |
| `iceberg_rest_distributed_insert_append` | IW-7 distributed INSERT append sink, column-list reorder/defaults, width mismatch error |
| `iceberg-ddl/iceberg_rest_schema_evolution` | updateSchema commit: ADD/RENAME/DROP COLUMN, INT→BIGINT widen |
| `iceberg/iceberg_rest_branch_tag_ddl` | updateRefs commit: CREATE BRANCH/TAG, branch write, FOR VERSION AS OF '<branch>' |
| `iceberg-ddl/iceberg_rest_v3_default_columns` | format-v3 ADD COLUMN with DEFAULT + initial-default backfill + v2 rejection |
| `iceberg/iceberg_rest_time_travel` | `FOR VERSION AS OF '<branch>'` against REST loadTable + cross-ref join |
| `iceberg_rest_view_replace` | view commit: CREATE OR REPLACE VIEW with unchanged columns, changed columns and an identical definition |

`iceberg_rest_metadata_tables` (`$snapshots` / `$refs` / `$history` count
assertions) was removed pending an analyzer fix for 3-part metadata-table
references; see the spawn-out task in the project notes.

## Running

Use `--suite iceberg-rest` for the current directory. To run the complete
original REST coverage across its current directories, prepare and bind the
fixture, then pass the exact members below to the runner.

```bash
docker/iceberg-rest/up.sh
fixture_publication="$(python3 -c 'from pathlib import Path; print(Path("docker/iceberg-rest/runtime/current/published").resolve(strict=True))')"
source "$fixture_publication/env.sh"

mkdir -p logs
attempt="$(mktemp -d "$PWD/logs/iceberg-rest-verify.XXXXXX")"
tools/ci/dev-test.sh prepare "$attempt/artifacts.json"
source tools/ci/lib/build_capabilities.sh
export NOVA_CI_ARTIFACT_RECEIPT="$attempt/artifacts.json"
export NOVAROCKS_BIN="$(ci_bound_binary novarocks)"
sql_runner="$(ci_bound_binary novarocks-sql-test)"

members=(
  --member sql-case:iceberg/iceberg_rest_branch_tag_ddl
  --member sql-case:iceberg/iceberg_rest_cardinality
  --member sql-case:iceberg-rest/iceberg_rest_ctas_many_files
  --member sql-case:iceberg-dml/iceberg_rest_distributed_delete
  --member sql-case:iceberg-rest/iceberg_rest_distributed_insert_append
  --member sql-case:iceberg-rest/iceberg_rest_insert_select
  --member sql-case:iceberg-ivm/iceberg_rest_ivm_change_op_delta_source
  --member sql-case:materialized-view/iceberg_rest_mv_ddl_errors
  --member sql-case:materialized-view/iceberg_rest_mv_storage_capability_required
  --member sql-case:mv-storage/iceberg_rest_mv_target_catalog
  --member sql-case:iceberg-ddl/iceberg_rest_namespace_ddl
  --member sql-case:iceberg-ddl/iceberg_rest_schema_evolution
  --member sql-case:iceberg-rest/iceberg_rest_standard_ctas
  --member sql-case:iceberg-ddl/iceberg_rest_table_ddl
  --member sql-case:iceberg/iceberg_rest_time_travel
  --member sql-case:iceberg-rest/iceberg_rest_update_merge
  --member sql-case:iceberg-ddl/iceberg_rest_v3_default_columns
  --member sql-case:iceberg-rest/iceberg_rest_view_materialized_view_guard
  --member sql-case:iceberg-rest/iceberg_rest_view_replace
  --member sql-case:iceberg-rest/pir8_iceberg_write_sink_shape
  --member sql-case:iceberg/time_travel_unreferenced_snapshot_schema
  --member sql-case:iceberg-rest/timestamp_ns_roundtrip
  --member sql-case:iceberg-rest/trc6c_temporal_ctas
  --member sql-case:iceberg-rest/trino_prepared_write
  --member sql-case:iceberg-rest/writer_hot_partition
  --member sql-case:iceberg-rest/writer_partition_affinity
  --member sql-case:iceberg-rest/writer_target_size
)
"$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --cluster-mode cross-process --cluster-size 3 --mode verify \
  "${members[@]}"
```

After intentional behavior changes, use `--mode record` with the exact members
whose results need to change. Review their golden files in their current
`result/` directories.

## Conventions

Every case file uses three-part naming
`ice_rest.<db>_${uuid0}.<tbl>_${uuid0}` so parallel runs do
not collide.

普通 `--mode record` 从目标端录制；已有旧期望的协议迁移使用受等价约束的 `--convert-legacy`，不能靠直接重录覆盖 mismatch。格式与转换规则见 [SQL README](../../README.md#golden-格式)。

SQL runner 配置使用 `[cluster].trino_port`（生成环境为 `NOVA_ENV_TRINO_PORT`），命令行覆盖使用 `--trino-port`。就绪行中的 `trino_port` 是本机 SQL 端口，`http_port` 是主监听。核对 READY 的 PID 与本次进程一致。
