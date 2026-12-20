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

# 用 SSB SF1 检查连接顺序

[性能诊断](README.md) · [部署独立进程](../deployment/README.md)

在同一套本机 1 FE + 3 BE 上，用同一份数据和两种会话设置执行 Q2.1。先确认结果一致，再比较计划及客户端总耗时。整个实验只读共享表。使用单独的 REST 命名空间，不在共享表上执行 DDL、DML 或 `ANALYZE`。

## 1. 准备独立进程和客户端

以下使用 macOS、Bash、Docker Compose v2、Python 3、AWS CLI v2、curl、jq、OpenSSL 和 [Trino CLI 484](../clients/README.md)。在仓库根目录使用同一 Bash 终端。任何一步失败都先停下，已完成注册时按第 6 节清理。不要打开命令回显。

1. 按[构建与安装](../deployment/README.md#构建与安装)准备一套新的目录、密钥和安装包。可选快速入门的 dev 构建，记录选用的构建模式。保留 `RUN`、`L`、`FE`，暂不启动进程。
2. 只执行[扩至三个 BE](../deployment/README.md#扩至三个-be)的第一个代码块，创建 `be2` 和 `be3` 的目录。下面会给全部角色增加同一个 Catalog。
3. 将 `CLI` 设为本机 Trino CLI 484 可执行文件的绝对路径。下方使用 `trino` 已在 PATH 中的情形。CLI 只连接 NovaRocks，不启动 Trino 服务。

```bash
set -o pipefail
CLI=${CLI:-$(command -v trino)}
"$CLI" --version
git status --short --branch
git rev-parse HEAD | tee "$RUN/revision"
"$L" --build-info > "$RUN/build-info.json"
jq '{source_commit, node_version, rustc_identity}' "$RUN/build-info.json"
sysctl -n hw.logicalcpu hw.memsize
docker info --format '{{.NCPU}} {{.MemTotal}}'
```

FE 与三个 BE 共享宿主机资源。Docker Desktop 中的存储、REST 和 Spark 共用虚拟机配额，也消耗宿主资源。若全部角色都在容器里，还要把引擎纳入同一虚拟机预算，见[容器配置](#linux-容器中的差异)。

### 留下可比较的环境记录

记录宿主型号、CPU、内存、负载、构建模式和 `source_commit`。`git rev-parse HEAD` 表示工作树基准，已安装程序以 `--build-info` 为准。再记 Docker 虚拟机的总 CPU、内存和各服务的单独限额。这里 CLI 和四个 NovaRocks 进程直接运行在宿主机，数据服务在 Docker 内。

| 证据 | 何时保存 | 两组应当如何对应 |
|---|---|---|
| revision、build-info、节点与资源 | 启动后、测量前 | 同一构建、同三个 BE 进程，记录背景负载差异 |
| ready.json、ssb.json 和 register 文件 | 注册成功时 | 每张表的 metadata_uri、行数、当前快照 ID 相同 |
| 四张输入表的 `.stats` 和计划里的统计来源 | 比较前 | 同一份统计，组间不执行 ANALYZE。customer 已登记但 Q2.1 不读 |
| 各 BE 的文件缓存开关、命中和占用 | 预热前后及计时结束后 | 按[分角色采样](../administration/observations.md#每轮采样比较什么)保存。即使 BE 文件缓存关闭，操作系统和 MinIO 仍可能已预热 |
| 会话实际值、结果、计划和各轮耗时 | 每组运行时 | 唯一有意改变的条件是搜索阈值。保留三轮时间 |

## 2. 准备 SSB SF1

仓库的[共享测试环境](../../../../../docker/iceberg-rest/README.md)提供数据服务。
下列供给和数据脚本只负责外部依赖。第 3、4 节直接配置并启动 NovaRocks。
若 `nr-fixture-shared` 已正常运行且工作树已有对应的 compose.env，跳过供给和 `up`，直接定义变量并用 `ps` 核对服务。

```bash
fixture=docker/iceberg-rest
local_env="$fixture/runtime/local"
docker/fixture-inputs/provision.sh --consumer iceberg-rest --compose-env "$local_env/compose.env"
compose=(docker compose --env-file "$local_env/compose.env" -p nr-fixture-shared -f "$fixture/compose.yml")
"${compose[@]}" up -d --wait --no-recreate
"${compose[@]}" ps
```

默认 MinIO 和 REST 端口为 28000 和 28002。复用已运行的项目时，先核对 `ps` 显示的端口。
若使用了自定义端口或凭据，生成配置前从该项目恢复实际值。默认部署可跳过这个代码块。
在本机受信任的测试环境中操作，不要开启 `set -x` 或打印凭据。

```bash
export NOVA_ENV_MINIO_PORT=$("${compose[@]}" port minio 9000 | cut -d: -f2)
export NOVA_ENV_MINIO_CONSOLE_PORT=$("${compose[@]}" port minio 9001 | cut -d: -f2)
export NOVA_ENV_REST_PORT=$("${compose[@]}" port rest 8181 | cut -d: -f2)
export NOVA_ENV_REST_MV_PORT=$("${compose[@]}" port rest-mv 8181 | cut -d: -f2)
export NOVA_ENV_SPARK_PORT=$("${compose[@]}" port spark 4040 | cut -d: -f2)
export MINIO_ROOT_USER=$("${compose[@]}" exec -T minio printenv MINIO_ROOT_USER)
export MINIO_ROOT_PASSWORD=$("${compose[@]}" exec -T minio printenv MINIO_ROOT_PASSWORD)
```

在仓库根目录生成本工作树的数据配置。若已有匹配当前服务和 SF1 的 `env.sh` 与数据集描述，可跳过生成命令。后面沿用安装时的目录和内部密钥。

```bash
python3 "$fixture/generate-config.py" --dataset ssb=1
original_secret=$NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET
source "$local_env/env.sh"
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=$original_secret
unset original_secret
REST="$NOVAROCKS_ICEBERG_REST_URI/v1"
curl -fsS "$REST/config" -o /dev/null
producer=tests/sql/fixtures/benchmarks/bootstrap_benchmark_data.sh
dataset=(--suite ssb --scale 1 --resolved-dataset "$local_env/datasets/ssb-1.json")
"$producer" "${dataset[@]}" --ensure
"$producer" "${dataset[@]}" --check > "$RUN/ready.json"
jq -e '.state == "ReadyValid"' "$RUN/ready.json"
```

`--ensure` 优先复用符合[数据集约定](../../../../../tests/sql/fixtures/benchmarks/README.md)的 READY 数据，缺失时用标准生成器和 Spark 构建。
检查不通过先核对项目、端口、凭据和数据集版本。不要清空共享卷。

`manifest_uri` 是目录。只下载本次发布的清单，保留其中的原始 `metadata_uri`，包括 `s3a://` 前缀。
下面的 AWS 环境变量只在子 Shell 内生效。

```bash
(
  export AWS_ACCESS_KEY_ID="$AWS_S3_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$AWS_S3_SECRET_ACCESS_KEY"
  export AWS_DEFAULT_REGION=us-east-1 AWS_PAGER=""
  unset AWS_SESSION_TOKEN AWS_PROFILE
  manifest=$(jq -er '.manifest_uri' "$RUN/ready.json")
  aws --endpoint-url "$AWS_S3_ENDPOINT" s3 cp "$manifest/" "$RUN/manifest/" \
    --recursive --exclude '*' --include 'part-*' --only-show-errors
)
jq -es 'select(length == 1) | .[0] |
  select((.tables | map(.name) | sort) == ["customer","dates","lineorder","part","supplier"])' \
  "$RUN"/manifest/part-* > "$RUN/ssb.json"
jq -r '.tables[] | [.name, .rows, .metadata_uri] | @tsv' "$RUN/ssb.json"
```

## 3. 给四个角色安装 Catalog

仅使用本次实验新建的目录。每个角色通过 `secrets.toml` 读取自己的环境值。下列内存设置只写一次。已有同名配置时编辑原值，避免重复键。

```bash
for role in fe be1 be2 be3; do
  dir="$RUN/$role"
  mkdir -p "$dir/catalog"
  echo 'novarocks.runtime.mem-limit=3072M' >> "$dir/novarocks.properties"
  cat > "$dir/catalog/iceberg.properties" <<'EOF'
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=${ENV:NOVAROCKS_ICEBERG_REST_URI}
fs.s3.enabled=true
s3.endpoint=${ENV:AWS_S3_ENDPOINT}
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:AWS_S3_ACCESS_KEY_ID}
s3.aws-secret-key=${ENV:AWS_S3_SECRET_ACCESS_KEY}
EOF
done
```

`3072M` 是每个进程的配置值，四份合计 12 GiB。它不限制整机 RSS。根据可用内存调整并记录实际值，整个对照期间保持不变。

## 4. 启动并核对三个 BE

按[启动两个进程](../deployment/README.md#启动两个进程)预检并启动 FE 和 BE1。确认 FE 主监听正常、BE1 可调度。再执行[扩容](../deployment/README.md#扩至三个-be)的第二个代码块预检并启动 BE2、BE3。保留原终端的凭据和地址。

```bash
client=("$CLI" --server "$FE" --user root)
curl -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/workers" > "$RUN/workers.json"
jq -e '([.workers[] | select(.identity_verified and .eligible) | .node_id] | sort)
       == ["demo-be1","demo-be2","demo-be3"]' "$RUN/workers.json"
"${client[@]}" --execute 'SELECT node_id, coordinator, state FROM system.runtime.nodes ORDER BY node_id'
```

等检查返回 `true` 且一个 FE 与三个 BE 都处于 `active` 再继续。如有差异请[逐个检查节点](../administration/cluster.md)。

## 5. 注册五张表，检查 Join Reorder

### 注册本次查询使用的 schema

在同一个 Iceberg REST 服务上创建随机命名的 namespace。只在创建成功后继续。若返回 409，换一个名字重新创建，
不要注册到已有的 namespace。注册引用共享数据，本节只运行只读查询。

```bash
NS="ssb_$(openssl rand -hex 6)"
curl -fsS -X POST "$REST/namespaces" -H 'Content-Type: application/json' \
  --data "$(jq -nc --arg ns "$NS" '{namespace:[$ns],properties:{}}')" \
  -o "$RUN/namespace.json" &&
  jq -e --arg ns "$NS" '.namespace == [$ns]' "$RUN/namespace.json"
```

确认上一条输出 `true`。按表保存成功记录，若中途失败，可直接用第 6 节撤销已完成的注册。

```bash
jq -r '.tables[] | [.name, .metadata_uri] | @tsv' "$RUN/ssb.json" > "$RUN/tables.tsv"
while IFS=$'\t' read -r table location; do
  curl -fsS -X POST "$REST/namespaces/$NS/register" -H 'Content-Type: application/json' \
    --data "$(jq -nc --arg t "$table" --arg m "$location" '{name:$t,"metadata-location":$m}')" \
    -o "$RUN/register-$table.json" || break
  echo "$table" >> "$RUN/registered"
  jq -e --arg m "$location" '."metadata-location" == $m' "$RUN/register-$table.json" || break
done < "$RUN/tables.tsv"

test "$(wc -l < "$RUN/registered")" -eq 5
```

确认五次校验都返回 `true` 且最后一条命令成功，再继续。只要有一次失败，就从第 6 节执行清理。

```bash
sql=("${client[@]}" --catalog iceberg --schema "$NS")
"${sql[@]}" --output-format ALIGNED --execute 'SHOW TABLES'
"${sql[@]}" --execute 'SELECT count(*) FROM lineorder'
```

应列出 `customer`、`dates`、`lineorder`、`part`、`supplier`，事实表有 6,001,171 行。
需要交互查询时执行 `"${sql[@]}" --disable-auto-suggestion`，用 `exit` 退出。

### 先检查查询结果

[Q2.1](../../../../../tests/sql/correctness/ssb/sql/q2.1.sql) 把 `lineorder` 与日期、商品、供应商连接，按年份和品牌汇总收入。下面只改变[重排阈值](../configuration/session.md#系统)，先核对当前默认值为 4，对照会话为 3。若默认值不同，记录版本及实际值并重新选择唯一变量。不要把 3 当成推荐配置。

```bash
Q=$(cat tests/sql/correctness/ssb/sql/q2.1.sql)
alt=(--session novarocks_cbo_max_reorder_node_use_exhaustive=3)
prop="SHOW SESSION LIKE 'novarocks_cbo_max_reorder_node_use_exhaustive'"
"${sql[@]}" --output-format TSV --execute "$prop"
"${sql[@]}" "${alt[@]}" --output-format TSV --execute "$prop"
tail -n +4 tests/sql/correctness/ssb/result/q2.1.result > "$RUN/expected.tsv"
"${sql[@]}" --output-format TSV --execute "$Q" > "$RUN/default.tsv"
"${sql[@]}" "${alt[@]}" --output-format TSV --execute "$Q" > "$RUN/threshold3.tsv"
diff -u "$RUN/expected.tsv" "$RUN/default.tsv"
diff -u "$RUN/expected.tsv" "$RUN/threshold3.tsv"
wc -l "$RUN/default.tsv" "$RUN/threshold3.tsv"
```

两次都应返回 280 行，两个 `diff` 都没有输出。若不一致，先核对数据集、表版本、客户端格式和排序，停止比较耗时。

### 比较统计信息和计划

```bash
for table in lineorder dates part supplier; do
  "${sql[@]}" --output-format TSV --execute "SHOW STATS FOR $table" > "$RUN/$table.stats"
done
plan="EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT' $Q"
"${sql[@]}" --output-format TSV --execute "$plan" > "$RUN/default.plan"
"${sql[@]}" "${alt[@]}" --output-format TSV --execute "$plan" > "$RUN/threshold3.plan"
diff -u "$RUN/default.plan" "$RUN/threshold3.plan" > "$RUN/q21.diff" || test "$?" -eq 1
grep -E 'HASH JOIN|PORT 1 |SCAN .*\.lineorder ' "$RUN/default.plan" "$RUN/threshold3.plan"
```

1. 从 `SCAN …lineorder` 沿树向上读。用 `PORT 1`、连接键和输入引用辨认每一层的另一侧，必要时跨 fragment 追踪。记录实际连接顺序、广播或分区方式和估算行数。
2. `p_category = 'MFGR#12'` 与 `s_region = 'AMERICA'` 分别过滤商品和供应商，日期表没有过滤。结合统计和[实际执行](README.md#核对实际执行)检查每一步淘汰的行数。只看 SQL 中表的顺序无法推断实际顺序。
3. `diff` 也会列出计划 ID 等变化。若树形、连接键和分布相同，记录“本次未改变连接计划”，避免将耗时差归因于重排。

例如，一次本机 dev 构建的 SF1 实验中，默认计划从事实表开始依次连接 `dates → part → supplier`，对照计划为 `part → supplier → dates`。判断依据是从内到外的连接键依次为 `d_datekey → p_partkey → s_suppkey` 和 `p_partkey → s_suppkey → d_datekey`。实际顺序随统计和优化器版本变化。

详见[逐层还原连接工作量](join-order.md)，包括实际行数和恢复默认值后的第三轮。

### 复核快照和结果行

注册成功并取得两组结果后，用原始 JSON 的整数读取当前快照 ID，避免将长整数转换成双精度数。完整 REST 响应可能含存储配置，不要直接贴到工单。两组 TSV 不含表头，应与仓库预期逐行相同。

```bash
python3 - "$RUN" <<'PY'
from pathlib import Path
import json
import sys
root = Path(sys.argv[1])
for table in json.loads((root / 'ssb.json').read_text())['tables']:
    name = table['name']
    reg = json.loads((root / f'register-{name}.json').read_text())
    assert reg['metadata-location'] == table['metadata_uri']
    print(name, table['rows'], reg['metadata']['current-snapshot-id'])
expected = (root / 'expected.tsv').read_bytes()
for group in ('default', 'threshold3'):
    assert (root / (group + '.tsv')).read_bytes() == expected
print(len(expected.splitlines()))
PY
```

本版 SF1 的预期文件有 280 行。计划的成本项是估算，不能当成实际扫描字节。若需解释单条 SQL 内部时间，单独按[同一投影](walkthrough.md)取 EXPLAIN ANALYZE，保留对应查询 ID。不要将打印计划的时间算入下方六次计时。

### 记录客户端时间

前面的结果核对也让两组各预热一次。以下按默认、对照的顺序各做三次，保留每次的结果和时间。若任一步报错，先停止并核对输出。

```bash
(
  set -e
  TIMEFORMAT='%3R'
  for round in 1 2 3; do
    for label in default threshold3; do
      opts=()
      if [ "$label" = threshold3 ]; then opts=("${alt[@]}"); fi
      prefix="$RUN/$label-$round"
      { time "${sql[@]}" "${opts[@]}" --output-format TSV --execute "$Q" > "$prefix.tsv"; } 2> "$prefix.time"
      diff -u "$RUN/expected.tsv" "$prefix.tsv"
      printf '%s %s ' "$label" "$round"
      cat "$prefix.time"
    done
  done
)
```

时间单位为秒，包含 JVM 启动、网络和读取终页。文件中若有 CLI 日志，需和计时行分开。先列出各轮数值，再比较中位数与波动。固定顺序、缓存和宿主机负载都可能影响差异。它们只说明本次环境中的观察结果。扩展到 [Q2.2](../../../../../tests/sql/correctness/ssb/sql/q2.2.sql) 或 [Q3.1](../../../../../tests/sql/correctness/ssb/sql/q3.1.sql) 时同时替换 SQL、预期文件和输出目录。

## 6. 停服和撤销注册

所有查询完成后按[正常停机](../deployment/README.md#正常停机)停止本次的 FE 和三个 BE。保留 `$RUN` 中的构建信息、计划、时间及日志。

只在第 5 节成功创建 namespace 后执行。显式设置 `purgeRequested=false`，只删除 REST 里的登记信息。
不要用 `DROP TABLE`、清空 MinIO 或删除共享 Compose 卷。

```bash
(
  set -e
  jq -e --arg ns "$NS" '.namespace == [$ns]' "$RUN/namespace.json"
  if test -f "$RUN/registered"; then
    while read -r table; do
      curl -fsS -X DELETE "$REST/namespaces/$NS/tables/$table?purgeRequested=false"
    done < "$RUN/registered"
  fi
  curl -fsS -X DELETE "$REST/namespaces/$NS"
)
```

## Linux 容器中的差异

以下用于改在 Docker Desktop 的 Linux 虚拟机内启动四个角色。使用新的工作目录，先按第 1 节创建角色目录与客户端环境，保留 `RUN` 和 `FE`，跳过宿主原生服务的启动。按[构建 Linux 可执行文件](../deployment/containers.md#构建-linux-可执行文件)生成 `stack`、`image` 和 `$RUN/linux/novarocks`。只执行该节的准备和构建两个代码块，跳过其启动与清理。用同一基础镜像运行并采集容器程序的构建身份。

```bash
docker run --rm -v "$RUN/linux/novarocks:/app/novarocks:ro" \
  --entrypoint /app/novarocks "$image" --build-info > "$RUN/linux/build-info.json"
```

核对 `rustc -Vv` 的 host。使用第 2、3 节准备数据和角色文件，接着用以下命令替换容器内的路径、
公告地址和发现入口。REST 和 MinIO 也要用 Docker 网络内的地址，宿主终端的 `REST` 保持不变。

```bash
for role in fe be1 be2 be3; do
  cat > "$RUN/$role/node.properties" <<EOF
node.environment=demo
node.id=demo-$role
node.data-dir=/data/novarocks
node.internal-address=$stack-$role
node.bind-ip=0.0.0.0
EOF
done
for i in 1 2 3; do
  sed -i.bak "s|^discovery.uri=.*|discovery.uri=http://$stack-fe:18040|" "$RUN/be$i/config.properties"
  mv "$RUN/be$i/config.properties.bak" "$RUN/be$i-host.properties"
done

common=(--network "$NOVA_ENV_COMPOSE_NETWORK"
  -v "$RUN/linux/novarocks:/artifact/novarocks:ro" --entrypoint /artifact/novarocks
  -e NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET
  -e AWS_S3_ACCESS_KEY_ID -e AWS_S3_SECRET_ACCESS_KEY
  -e NOVAROCKS_ICEBERG_REST_URI=http://rest:8181 -e AWS_S3_ENDPOINT=http://minio:9000)
for role in fe be1 be2 be3; do
  docker run --rm "${common[@]}" -v "$RUN/$role:/config:ro" "$image" \
    run --etc-dir /config --print-config --format json > "$RUN/$role.json" || break
  jq -er 'select(.outcome == "prepared") | .roles[].role' "$RUN/$role.json" || break
done
```

这四个容器和数据服务共用 Docker Desktop 虚拟机的 CPU 和内存。没有为引擎单独创建资源组。
`--memory` 作用于单个容器。用 `docker info` 记录虚拟机总量。只在可信测试网络里使用这个明文 HTTP 示例。

```bash
docker info --format 'arch={{.Architecture}} cpus={{.NCPU}} memory={{.MemTotal}}'
docker run -d --name "$stack-fe" "${common[@]}" -p 127.0.0.1:18040:18040 \
  -v "$RUN/fe:/config:ro" "$image" run --etc-dir /config
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "$FE/v1/info" | jq .
docker run -d --name "$stack-be1" "${common[@]}" \
  -v "$RUN/be1:/config:ro" "$image" run --etc-dir /config
docker run -d --name "$stack-be2" "${common[@]}" \
  -v "$RUN/be2:/config:ro" "$image" run --etc-dir /config
docker run -d --name "$stack-be3" "${common[@]}" \
  -v "$RUN/be3:/config:ro" "$image" run --etc-dir /config
```

回到第 4 节最后一个代码块检查集群，再执行第 5 节。以下命令替换第 6 节中宿主进程的停机命令。
最后仍需按第 6 节撤销注册。构建卷只存放本次构建缓存，确认无需复用后可用 `docker volume rm "$stack-build"` 删除。

```bash
docker stop --timeout -1 "$stack-fe"
docker stop --timeout -1 "$stack-be1" "$stack-be2" "$stack-be3"
for role in fe be1 be2 be3; do
  docker logs "$stack-$role" > "$RUN/$role.log" 2>&1
  docker rm "$stack-$role"
done
```
