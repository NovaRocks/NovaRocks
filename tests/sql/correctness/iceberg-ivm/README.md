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

## Iceberg 物化视图的增量刷新

使用 Iceberg 目录中的 `CREATE MATERIALIZED VIEW ... AS SELECT ...` 创建目标。
覆盖首次发布、追加、撤回、无需更改的刷新、仅推进记录、状态更新和目标清理。
对同一快照上的当前投影和显式主分支，分别核对新增行使用的字段 ID。

需要目录隔离的成员使用独占 REST 服务和 1FE+3BE。在 ECS 上，
[独占项目](../../../../docker/iceberg-rest/README.md#阿里云-oss-开发机)复用任务的共享 OSS，单独分配数据前缀。
其他工作树的对象不参与本组目录清理检查。

Recommended invocation:

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg-ivm \
  --cluster-mode cross-process --cluster-size 3 \
  --mode verify
```

SQL runner 经 Trino HTTP 协议访问 FE；配置使用 `[cluster].trino_port`（生成环境为 `NOVA_ENV_TRINO_PORT`），命令行覆盖使用 `--trino-port`。golden 的类型、单元格与迁移规则见 [SQL README](../../README.md#golden-格式)。
