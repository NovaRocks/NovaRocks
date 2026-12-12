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

# Iceberg REST、对象存储与 Spark 测试环境

默认开发拓扑共用一个 `nr-fixture-shared` Compose 项目。工作树各自拥有
`runtime/local/env.sh`、`sql-test.toml`、FE/BE 角色目录、Spark 配置和本机运行数据。
默认宿主端口分别为 MinIO 28000、控制台 28001、stock REST 28002、MV REST 28003、Spark 28004。

## 从新工作树准备共享环境

在仓库根目录供给镜像并启动共享项目。第二个工作树用同样的项目名和
`--no-recreate` 启动时会保留原有服务。

```bash
fixture=docker/iceberg-rest
docker/fixture-inputs/provision.sh --consumer iceberg-rest --compose-env "$fixture/runtime/local/compose.env"
docker compose --env-file "$fixture/runtime/local/compose.env" -p nr-fixture-shared \
  -f "$fixture/compose.yml" up -d --wait --no-recreate
python3 "$fixture/generate-config.py"
source "$fixture/runtime/local/env.sh"
```

同一工作树可重新生成配置并保留既有的角色身份、端口和数据目录。
`spark-sql.sh` 的无参入口使用生成的 Iceberg v3 示例。传入文件时执行该文件原文。
Spark 和容器内 Trino 走所选 Compose 网络，宿主 FE/BE 走生成的宿主地址。

使用相同 Compose 参数执行 `ps` 查看服务。维护者在升级窗口先执行 `down`
保留卷，再按新镜像供给结果执行 `up -d --wait`。清理工作树生成文件可单独执行，
共享容器和数据归共享项目。

## 需要独占项目的 SQL

`nr-fixture-exclusive` 使用独立的网络和卷。MinIO、stock REST、带 hook 的 MV REST、
Spark 和控制端点分别监听 29000、29002、29003、29004、29005。先取得该项目的使用窗口，
再执行以下命令。开发运行按生成的独占端点使用已有项目。专用 CI 可显式启用
`--reset-exclusive-fixture`，只在选中独占成员时于实际调用前重置一次本项目。

```bash
docker/fixture-inputs/provision.sh --consumer iceberg-rest-exclusive \
  --compose-env "$fixture/runtime/local/compose-exclusive.env"
python3 "$fixture/generate-config.py" --with-exclusive
(
  source "$fixture/runtime/local/env-exclusive.sh"
  docker compose --env-file "$NOVA_ENV_COMPOSE_ENV" -p "$NOVA_ENV_COMPOSE_PROJECT" \
    -f "$NOVA_ENV_COMPOSE_FILE" up -d --wait
)
source "$fixture/runtime/local/env.sh"
```

只在本次独占窗口内需要干净数据时，用相同独占参数执行 `down -v` 再启动。
工作树的 `[exclusive_fixture]` 与标准 `[env]` 一起交给 SQL runner，项目的选择取决于实际成员条件。
带 hook、文档图的用例使用 MV REST，stock 能力拒绝仍走独占项目的 stock REST。
Spark 配置与 FE/BE 投影使用相应项目实际服务。

## 阿里云 OSS

按 [Linux 安装器](../../tools/dev/README.md) 准备同地域 OSS 与 RAM role。
手工准备时使用 `iceberg-rest-oss` 供给镜像与 Python SDK，传入该任务的绝对 OSS 配置路径，
生成脚本导出到 Compose 所需的环境。Spark 与 REST 走 S3 兼容地址，FE/BE 安装本角色的原生 OSS 端点和访问范围。

```bash
docker/fixture-inputs/provision.sh --consumer iceberg-rest-oss --platform linux/amd64 \
  --oss-sdk-python 3.12 --compose-env "$fixture/runtime/local/compose.env"
python3 "$fixture/generate-config.py" --object-store-config "$oss_config"
source "$fixture/runtime/local/env.sh"
docker compose --env-file "$NOVA_ENV_COMPOSE_ENV" -p nr-fixture-shared -f "$NOVA_ENV_COMPOSE_FILE" \
  up -d --wait --no-recreate
```

准备者配置临时 OSS 前缀的生命周期策略。标准基准数据与其他保留输入使用独立前缀。
普通 OSS 冒烟运行共享项目，选集见 [ECS 开发验证说明](../../tools/ci/aliyun_ci/README.md)。

## 已准备的输入与实际清理

- [标准 READY 数据集](../../tests/sql/fixtures/benchmarks/README.md) 由准备者显式生成或导入并深检。runner 读取当前选中比例的 READY 一次，按原 manifest 注册并读回，在清理时解除登记。
- [HMS 手工准备](../iceberg-hive/README.md) 使用独立的 HMS 项目，保留准备输入中的快照和唯一名称。异常清理由准备者执行。
- [参照输入供给](../fixture-inputs/README.md) 继续使用仓库声明。镜像命令使用 `--pull never`，非镜像输入由显式结果路径绑定。
- [System runner](../../tests/system-test-runner/README.md) 按场景拥有私有 REST 和 MinIO。普通 SQL 完成 case/suite 清理后，按本次运行前缀尽力清理普通 REST schema，再实际退出所拥有的角色。

## 旧项目的一次性人工清理

旧 `nr-fixture-machine` 与本项目并存时，先结束仍用旧项目的运行并保留所需数据。
维护者执行以下命令盘点旧项目实际资源，按已确认的 ID 删除容器、网络和待废弃卷。
标准数据须先按 [READY 数据集说明](../../tests/sql/fixtures/benchmarks/README.md) 确认保留或导入。

```bash
old_project='label=com.docker.compose.project=nr-fixture-machine'
docker ps -a --filter "$old_project"
docker network ls --filter "$old_project"
docker volume ls --filter "$old_project"
docker rm -f "$old_container_id"
docker network rm "$old_network_id"
docker volume rm "$old_discardable_volume"
```

保留回执后，可将 `${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/fixture-machine` 和
旧工作树 `docker/iceberg-rest/runtime/current` 移到独立归档目录。新入口只使用
`runtime/local`。归属规则见 [ADR-0321](../../docs/adr/ADR-0321-consume-documented-sql-fixture-inputs.md)。

## External-Engine MV Read Interop

NovaRocks Iceberg materialized views are readable from other Iceberg-aware
engines (Spark, Trino, etc.) through this REST catalog, as long as they only
read. NovaRocks is the sole writer of MV tables; it detects and fails loud on
external writes (see below).

### MV package: one Iceberg table, one descriptor

Creating `CREATE MATERIALIZED VIEW mv_orders AS SELECT id, name FROM orders`
against a REST iceberg catalog produces one Iceberg table named `mv_orders`.
That table is the materialized authority. It holds every public MV output
column plus NovaRocks internal columns needed to apply refreshes (an apply-key
column such as `__nova_base_row_id`, and for aggregate MVs, per-aggregate state
columns). Iceberg table properties carry the apply-key wiring
(`novarocks.mv.apply-key.column`, `novarocks.mv.apply-key.source`,
`novarocks.mv.apply-key.field-id`, `novarocks.mv.hidden-columns` when aggregate
state exists) and the MV descriptor (`novarocks.mv.descriptor.package-id`,
`novarocks.mv.descriptor.hash`, `novarocks.mv.descriptor.inline`).

The descriptor is the boundary between external read columns and NovaRocks
internal columns: `visible_columns` lists the public read surface, while
`hidden_columns` lists implementation columns that external engines should not
select unless they are debugging or repairing an MV.

Reading the MV table's visible columns means reading already-materialized data
from the MV table — it is **not** a re-run of the MV's original base-table
query.

### Reading an MV from an external engine

```sql
-- Public read contract: select the descriptor's visible columns.
SELECT id, name FROM <catalog>.<namespace>.<mv_name>;

-- Schema-level contrast: the same table also carries internal columns
-- (e.g. __nova_base_row_id, and __agg_state_<alias> for aggregate MVs).
DESCRIBE <catalog>.<namespace>.<mv_name>;
```

Through this environment's REST catalog, that is `ice_rest.<namespace>.<name>`
from Spark and `<catalog>.<namespace>.<name>` from NovaRocks, where
`<catalog>` is whatever alias NovaRocks registered for the same REST
catalog/warehouse (the two engines see the same physical objects under their
own catalog aliases).

### External writes are a violation

NovaRocks refreshes validate that the MV table's Iceberg snapshot still
matches what NovaRocks itself last wrote (`validate_target_snapshot` in
`src/engine/mv/iceberg_refresh.rs`) before committing the next refresh. If
another engine committed to the MV table's `main` branch in between, the next
NovaRocks refresh fails loud with an explicit "modified outside NovaRocks"
error instead of silently absorbing or overwriting the foreign change.

### Verifying with Spark

`tests/sql/correctness/iceberg-compatibility/sql/novarocks_rest_minio_mv_table_read_by_spark.sql`
is the CI-gated recipe for this contract: NovaRocks creates and refreshes an
Iceberg MV in the REST `ice_rest`-backed catalog, then two Spark `spark-sql.sh`
steps read the MV table's visible materialized columns and verify that
`DESCRIBE` on the same table exposes the internal apply-key column. Run it
with the rest of the suite:

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg-compatibility --include-explicit --only novarocks_rest_minio_mv_table_read_by_spark \
  --mode verify
```

Linux 新开发节点的显式安装入口见 [Linux 环境准备](../../tools/dev/README.md)。Codex setup 显式供给镜像并生成本工作树配置。服务的启动沿上文 Compose 命令执行。
