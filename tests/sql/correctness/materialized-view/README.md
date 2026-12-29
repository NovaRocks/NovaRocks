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

## 物化视图 SQL 测试

这些用例通过 1FE+3BE 核对 Iceberg MV 的创建、刷新、点名读取与删除。
`mv_view_source_choices` 在同一查询内比较当前行、分支、标签和时间选择。
`mv_show_create` 同时核对嵌套视图经过不同路径时读取的行。

目录清理会发现同一 REST 服务中的其他 MV，单独改变对象名不足以隔离并行运行。
本组与 `iceberg-ivm` 一样使用独占 REST 目录。对象存储按所选环境提供。
在使用共享 OSS 的 ECS 上，按[独占项目说明](../../../../docker/iceberg-rest/README.md#阿里云-oss-开发机)配置专属前缀。
同一任务的普通 SQL 批次和 MV 批次分别使用各自的端点和目录。

The historical StarRocks-compatible MV cases from `dev/test/sql/test_materialized_view`
are parked under `legacy/`. They cover OLAP rewrite, refresh, status, privilege,
sync-MV, nested-MV, and partition-compensation behavior that is not the NIDL-C1
test-migration target and should be reintroduced only through a dedicated
lake-native rewrite or compatibility task.

Recommended invocation:

```bash
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --suite materialized-view \
  --cluster-mode cross-process --cluster-size 3 \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --mode verify
```

The runner expands `${uuid0}` style placeholders per run to avoid catalog,
database, and table name collisions.

SQL runner 经 Trino HTTP 协议访问 FE；配置使用 `[cluster].trino_port`（生成环境为 `NOVA_ENV_TRINO_PORT`），命令行覆盖使用 `--trino-port`。golden 的类型、单元格与迁移规则见 [SQL README](../../README.md#golden-格式)。
