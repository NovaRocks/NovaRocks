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

# HMS read-only compatibility fixture

先按 [HMS Compose 说明](../../../../docker/iceberg-hive/README.md) 启动共享
MinIO、Spark 与独立 HMS 项目，在同一 shell 中载入生成的两份 `env.sh`。
本用例显式选择，并使用 1FE+3BE 与 `-j 1`。

每次开始前，准备者先生成一对独有名称并保留命令中的 `namespace`，
随后运行 Spark producer。准备成功才会写入指定的 JSON。

```bash
namespace="iru7_$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
receipt="$PWD/logs/hms-$namespace.json"
mkdir -p logs
fixture=tests/sql/fixtures/iceberg-hms/fixture.py
python3 "$fixture" prepare "$namespace" --new-namespace "${namespace}_new" --receipt "$receipt"
```

将生成的文件路径写入本次 SQL runner 配置的 `[env]` 中的
`hms_prepared_input`。绝对路径和相对该 TOML 的路径均可使用。
从同一 shell 运行该显式套件。

```bash
cargo run --locked --profile dev --target-dir target \
  --manifest-path tests/sql/runner/Cargo.toml --bin novarocks-sql-test -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite iceberg-hms --include-explicit --mode verify -j 1
```

准备中断或 SQL 未到达最后的显式 cleanup 时，准备者用原名称收尾。
此命令同时处理尚未成功写出准备结果的部分输入。

```bash
python3 "$fixture" cleanup "$namespace" --new-namespace "${namespace}_new"
```

Spark creates format v1/v3 partitioned tables and a v2 unpartitioned table, a v2 position delete,
a v3 deletion vector, and v2 branch/tag references. Preparation checks for a PARQUET position-delete file on v2 and a PUFFIN deletion vector on v3; the v2 rows share one file to avoid a whole-file delete. Spark changes the v2 delete mode to copy-on-write after preparing its position delete, so both mutation modes can be refused through valid SQL requests. Tables use locations under
`<generated HMS warehouse>/iru7/<unique namespace>/`. NovaRocks only reads
these tables and attempts operations expected to be refused.

The before/after evidence includes namespace/table/view lists, each table's
**current** HMS metadata location (via `TableOperations.current()`), and every
object's key, etag and size. ListObjectsV2 uses two objects per page and rejects
missing or repeated continuation tokens. Inventory covers the private namespace
location and the exact Hive default namespace locations (including `.db`) for
attempted namespace/table creation. It never compares just one table's files.
Evidence is saved under `tests/sql/.runtime/hms-evidence/<namespace>/`.

Cleanup executes Spark PURGE/DROP, then deletes remaining objects only in those
unique namespace prefixes and verifies that they are empty. Shared HMS services,
other namespaces and other worktrees are retained. Connector entry tests cover
operations that cannot be reached through SQL on an HMS-managed MV, as HMS
cannot create that target.

The runner reads the explicit input file and binds the actual HMS URI, warehouse,
namespace pair, earliest snapshot, and table locations to the selected case. The
snapshot oracle and ADD FILES URI stay at q11/q12 and q40. The last step runs
the same cleanup command against the prepared name pair. The runner does not
invoke the producer or dispatch cleanup for an interrupted case.
