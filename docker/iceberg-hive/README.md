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

# Hive Metastore 测试环境

HMS 使用 `nr-fixture-hms` 项目、独立 Derby 卷和主机端口 28005。Spark 通过
共享 Compose 网络访问 `thrift://hms:9083`，NovaRocks 使用
`thrift://127.0.0.1:28005`。先启动 [共享 MinIO、REST 与 Spark](../iceberg-rest/README.md)，
再在仓库根目录执行以下命令。

```bash
source docker/iceberg-rest/runtime/local/env.sh
mkdir -p logs
docker/fixture-inputs/provision.sh --consumer derived:hive-metastore \
  --platform linux/amd64 --result "$PWD/logs/hms-image.json"
hms_image=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["derived_images"]["hive-metastore"]["alias"])' logs/hms-image.json)
python3 docker/iceberg-hive/generate-config.py --image "$hms_image"
source docker/iceberg-hive/runtime/local/env.sh

docker compose --env-file "$NOVA_ENV_HIVE_COMPOSE_ENV" \
  -p "$NOVA_ENV_HIVE_COMPOSE_PROJECT" -f "$NOVA_ENV_HIVE_COMPOSE_FILE" \
  up -d --wait --no-recreate
```

普通 Hive 的两个目录使用[独立的准备与回收入口](../../tests/sql/fixtures/hive/README.md)。
它们共用上述 HMS。容器使用 `NOVAROCKS_HIVE_CONTAINER_URI`，主机使用
`NOVAROCKS_ICEBERG_HMS_URI`。

Iceberg 按 [HMS 用例说明](../../tests/sql/fixtures/iceberg-hms/README.md) 手工准备本次
SQL 输入和清理中断的准备或用例。HMS 只读合同见
[ADR-0169](../../docs/adr/ADR-0169-read-only-hms-and-single-writer-admission.md)。

查看 HMS 项目用相同的 Compose 参数执行 `ps`。停止 HMS 时执行 `down`。
共享 MinIO 网络与 HMS 对象寿命由各自入口管理。使用 `down --volumes` 前，
先清理当前 Derby 中由准备者持有的所有 HMS 输入。

```bash
docker compose --env-file "$NOVA_ENV_HIVE_COMPOSE_ENV" \
  -p "$NOVA_ENV_HIVE_COMPOSE_PROJECT" -f "$NOVA_ENV_HIVE_COMPOSE_FILE" down
```
