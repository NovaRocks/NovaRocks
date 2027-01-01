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

## 三个 HMS 版本的显式协议对照

`connector/hive-hms-protocol` 只读三份分别准备的样本。每个版本使用独立容器、
Derby 库和回环端口。准备者用容器内的 HiveVersionInfo 核对发行版本，
用对应的 Java 客户端登记样本并回读。它还在两个目录各建一个临时分区
`ds=2026-01-02`，单取确认后删除，供读者验证按值单取的缺失语义。

同一份矩阵也可供 `connector/hive-hms-failover` 使用。将下方 `--only` 的值替换为该名称，
或者用 `--feature hive.hms-interop` 选取这两个显式场景。故障转移场景为每一版 HMS
临时绑定两个回环地址，分别控制连通性、TLS、身份初始化应答和查表回包。
两个代理指向同一服务，避免两个进程并发打开同一 Derby 库。
`failover-*.json` 按轮次保存候选、握手和各方法首次写入的记录。
代理只持有本轮套接字，退出时关闭。服务与数据仍由准备者回收。

先按上文生成配置并加载两份环境。需要共享 MinIO、Spark 和离线 JDK 构建镜像，
无须启动共享 HMS。不要把协议对照的 `matrix.json` 传给普通 Hive SQL 用例。
从仓库根目录执行，`$sys` 和 `$NOVAROCKS_BIN` 取同一次开发构建的 System 运行器与服务程序。

```bash
for recipe in derived:hive-metastore-313 derived:hive-metastore derived:hive-metastore-401 image:gradle-builder; do
  docker/fixture-inputs/provision.sh --consumer "$recipe" --platform linux/amd64 \
    --result "$PWD/logs/${recipe/:/-}.json" || exit 1
done
attempt="$(mktemp -d)" || exit 1
matrix="$attempt/services"
export NOVA_HIVE_PREPARED_INPUT="$matrix/matrix.json"
args=(--binary "$NOVAROCKS_BIN" --role-template-dir tools/ci/fixtures/system-scenarios-base
      --cluster-size 3 --only connector/hive-hms-protocol)
primary=0
cleanup=0
python3 docker/iceberg-hive/protocol.py prepare --run-dir "$matrix" &&
  "$sys" "${args[@]}" --check-run-inputs &&
  "$sys" "${args[@]}" --artifact-root "$attempt/evidence" || primary=$?
if test -d "$matrix"; then
  python3 docker/iceberg-hive/protocol.py cleanup --run-dir "$matrix" || cleanup=$?
fi
printf 'attempt=%s primary=%s cleanup=%s\n' "$attempt" "$primary" "$cleanup"
test "$primary" -eq 0 && test "$cleanup" -eq 0
```

三个子目录各自保存 `server.json` 和[普通 Hive 输入](../../tests/sql/fixtures/hive/README.md)
的全套回执。读者按默认目录、具名目录、默认目录的顺序检查库表、列、两种分区定位、
统计缺项和退款表指针。每个版本的 `hms-*.json` 记录实测或失败位置。
退款表 UUID 来自准备者对当前元数据文件的读取，HMS 只返回该文件的指针。
任一版本未完成都不能据此宣称三版互通。中断时先确认读者与准备者已退出，
再用相同目录重试 cleanup。它逐版检查所有者并收回该轮输入，保留共享环境。
