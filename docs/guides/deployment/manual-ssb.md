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

# 从源码手动部署 1 FE 和 3 BE，运行 SSB SF1

在一台 Mac 上编译同一个 `novarocks`，手写四份配置，依次启动 coordinator（FE）和三个 worker（BE）。
用 Trino CLI 484 连接 FE，核对 SSB SF1 的数据和 Q2.1 的执行计划。第 1～6 节用 macOS 原生进程，
Docker Desktop 运行 MinIO、Iceberg REST 和 Spark。需要复现 Linux 容器布局时，按[附录](#linux-容器部署)替换编译和启动步骤。

这是本地调试环境。FE 主 HTTP 端口同时提供 SQL、管理查询和 worker 公告，使用自报身份并仅绑定回环地址。
不要再设置 `novarocks.local-client.port` 或 `novarocks.local-client.user`。跨主机部署见[分布式部署](../../zh/user-guide/configuration/roles.md)
和[内部通信](../../zh/user-guide/security/internal-communication.md)。

## 1. 编译并准备客户端

准备 Git、rustup、Xcode Command Line Tools、Docker Compose v2、Python 3、curl、jq、OpenSSL、AWS CLI v2 和 Java（下面使用 JDK 17）。
在 NovaRocks 仓库根目录执行 `/bin/bash`，后续代码块使用同一个 Bash 会话。先确认检出的版本和本地改动。构建会包含工作树里的修改。
记下 `RUN` 的路径。遇到错误先检查该步的输出，确认成功后再继续。

```bash
umask 077
set -o pipefail
REPO=$(git rev-parse --show-toplevel)
cd "$REPO"
git status --short --branch
mkdir -p logs/experiments
RUN=$(mktemp -d "$REPO/logs/experiments/ssb-XXXXXXXX")
echo "$RUN"
git rev-parse HEAD | tee "$RUN/revision"
rustc -V
cargo -V
```

工具链由 [rust-toolchain.toml](../../../rust-toolchain.toml) 选择。先用 dev 构建验证流程。
需要 release 时在构建命令加 `--release`，并把 `debug` 换成 `release`，四个节点始终用同一个文件。

```bash
cargo build --locked -p novarocks-server --bin novarocks --target-dir "$REPO/target"
BIN="$REPO/target/debug/novarocks"
"$BIN" --build-info > "$RUN/build-info.json"
jq '{source_commit, node_version, rustc_identity}' "$RUN/build-info.json"
```

从官方镜像取出 CLI。`docker create` 不会启动 Trino 服务。已有同版本 CLI 可以直接设置 `CLI` 为它的绝对路径。

```bash
CLI="$RUN/trino"
cid=$(docker create trinodb/trino:484)
docker cp -L "$cid:/usr/sbin/trino" "$CLI"
docker rm "$cid"
"$CLI" --version
```

## 2. 准备 SSB SF1

仓库的[共享测试环境](../../../docker/iceberg-rest/README.md)提供数据服务。
下列供给和数据脚本只负责外部依赖。第 3、4 节直接配置并启动 NovaRocks。
若 `nr-fixture-shared` 已正常运行，跳过 `up`，直接用 `ps` 核对服务。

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

在仓库根目录生成本工作树的数据配置。后面只读取 `env.sh` 和数据集描述，FE 和 BE 的配置仍由第 3 节手写。

```bash
python3 "$fixture/generate-config.py" --dataset ssb=1
source "$local_env/env.sh"
REST="$NOVAROCKS_ICEBERG_REST_URI/v1"
curl -fsS "$REST/config" | jq .
producer=tests/sql/fixtures/benchmarks/bootstrap_benchmark_data.sh
dataset=(--suite ssb --scale 1 --resolved-dataset "$local_env/datasets/ssb-1.json")
"$producer" "${dataset[@]}" --ensure
"$producer" "${dataset[@]}" --check > "$RUN/ready.json"
jq -e '.state == "ReadyValid"' "$RUN/ready.json"
```

`--ensure` 优先复用符合[数据集约定](../../../tests/sql/fixtures/benchmarks/README.md)的 READY 数据，缺失时用标准生成器和 Spark 构建。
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

## 3. 写四份独立配置

以下端口只用于这个示例。启动前确认没有其他进程占用。每个 BE 的 HTTP、Data 和 Control 必须分别可达。

| 角色 | HTTP | Data RPC | Control RPC |
|---|---:|---:|---:|
| FE | 18040 | — | — |
| BE 1 | 18041 | 19081 | 19181 |
| BE 2 | 18042 | 19082 | 19182 |
| BE 3 | 18043 | 19083 | 19183 |

先设置共享密钥，创建各自的数据目录、日志设置、环境变量提供器和静态 catalog。四个目录中的 catalog 名都取 `iceberg`。
单引号包裹的 `<<'EOF'` 会保留 `${ENV:...}` 供 NovaRocks 启动时解析。密钥只生成一次，所有进程继承同一个值。

```bash
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=$(openssl rand -hex 32)
for role in fe be1 be2 be3; do
  dir="$RUN/$role"
  mkdir -p "$dir/catalog" "$RUN/data/$role"
  echo 'novarocks=INFO' > "$dir/log.properties"
  cat > "$dir/secrets.toml" <<'EOF'
[env]
secrets-provider.name = "env"
EOF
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

FE 负责 SQL 和调度，三个 BE 通过 `discovery.uri` 向 FE 公告。四个进程都使用 `ssb_manual` 环境和不同的 `node.id`。
`3072M` 是**每个进程**的内存配置，四份合计 12 GiB。它不限制整机 RSS，宿主机还要为系统及数据服务保留空间。

```bash
FE=http://127.0.0.1:18040
cat > "$RUN/fe/config.properties" <<'EOF'
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=18040
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
EOF
echo 'novarocks.runtime.mem-limit=3072M' > "$RUN/fe/novarocks.properties"

for role in fe be1 be2 be3; do
  cat > "$RUN/$role/node.properties" <<EOF
node.environment=ssb_manual
node.id=ssb-$role
node.data-dir=$RUN/data/$role
node.internal-address=127.0.0.1
node.bind-ip=127.0.0.1
EOF
done

for i in 1 2 3; do
  cat > "$RUN/be$i/config.properties" <<EOF
coordinator=false
http-server.http.port=$((18040+i))
discovery.uri=$FE
internal-communication.shared-secret=\${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
EOF
  cat > "$RUN/be$i/novarocks.properties" <<EOF
novarocks.internal-communication.port=$((19080+i))
novarocks.internal-communication.control-port=$((19180+i))
novarocks.runtime.mem-limit=3072M
EOF
done
```

## 4. 预检并逐个启动

先预览。四份都应返回 `prepared`，角色依次是 `coordinator` 和三个 `worker`。遇到拒绝时打开对应 JSON，
根据 `required_changes` 修正后再启动。预检不验证存储可读性。

```bash
for role in fe be1 be2 be3; do
  "$BIN" run --etc-dir "$RUN/$role" --print-config --format json > "$RUN/$role.json" || break
  jq -er 'select(.outcome == "prepared") | .roles[].role' "$RUN/$role.json" || break
done
```

先启动 FE，等 `/v1/info` 可以访问，再启动三个 BE。保持这个终端打开，记录的 PID 用于第 6 节停服。

```bash
"$BIN" run --etc-dir "$RUN/fe" > "$RUN/fe.log" 2>&1 &
fe_pid=$!
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "$FE/v1/info" | jq .

"$BIN" run --etc-dir "$RUN/be1" > "$RUN/be1.log" 2>&1 &
be1_pid=$!
"$BIN" run --etc-dir "$RUN/be2" > "$RUN/be2.log" 2>&1 &
be2_pid=$!
"$BIN" run --etc-dir "$RUN/be3" > "$RUN/be3.log" 2>&1 &
be3_pid=$!
```

等几秒后检查集群。`eligible_worker_count` 要达到 3，SQL 应列出一个 coordinator 和三个 active worker。
若缺少节点，先执行 `tail -n 50 "$RUN/be1.log"`（替换为对应节点），再核对端口、内部密钥、版本和 catalog。
容器模式使用 `docker logs "$stack-be1"`。无需手工添加 BE。

```bash
curl -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/cluster" |
  jq -e '.cluster.eligible_worker_count == 3'
client=("$CLI" --server "$FE" --user root --timezone Asia/Shanghai)
"${client[@]}" --output-format ALIGNED --execute \
  'SELECT node_id, node_version, coordinator, state FROM system.runtime.nodes ORDER BY node_id'
```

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

sql=("${client[@]}" --catalog iceberg --schema "$NS")
"${sql[@]}" --output-format ALIGNED --execute 'SHOW TABLES'
"${sql[@]}" --execute 'SELECT count(*) FROM lineorder'
```

应列出 `customer`、`dates`、`lineorder`、`part`、`supplier`，事实表有 6,001,171 行。
需要交互查询时执行 `"${sql[@]}" --disable-auto-suggestion`，用 `exit` 退出。

### 仅改变一个会话参数

读取仓库中的 [Q2.1](../../../tests/sql/correctness/ssb/sql/q2.1.sql)，它将事实表与日期、商品和供应商三张维表连接。
保留默认计划，再把穷举重排的阈值从默认的 4 临时设为 3。此设置只对带 `--session` 的客户端请求生效。

```bash
Q=$(cat tests/sql/correctness/ssb/sql/q2.1.sql)
alt=(--session novarocks_cbo_max_reorder_node_use_exhaustive=3)
plan="EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT' $Q"
"${sql[@]}" --output-format TSV --execute "$plan" > "$RUN/default.plan"
"${sql[@]}" "${alt[@]}" --output-format TSV --execute "$plan" > "$RUN/threshold3.plan"
diff -u "$RUN/default.plan" "$RUN/threshold3.plan" > "$RUN/q21.diff" || test "$?" -eq 1
grep -E 'HASH JOIN|PORT 1 |SCAN .*\.lineorder ' "$RUN/default.plan" "$RUN/threshold3.plan"
```

从 `SCAN …lineorder` 向上读，依次看每个 `HASH JOIN` 的右输入 `PORT 1`。例如在提交 `5b968dd107` 的 SF1 数据上，
默认计划从内到外依次是 `d_datekey → p_partkey → s_suppkey`，对照计划是 `p_partkey → s_suppkey → d_datekey`。
日期维表没有过滤条件，而商品和供应商分别按 `p_category` 和 `s_region` 过滤。先连接能淘汰更多事实行的维表可能
减少后续工作。统计信息、数据布局和优化器版本都可能改变计划。计划标识也会变化，仅凭 `diff` 有输出不能判断连接顺序。

```bash
time "${sql[@]}" --output-format TSV --execute "$Q" > "$RUN/default.tsv"
time "${sql[@]}" "${alt[@]}" --output-format TSV --execute "$Q" > "$RUN/threshold3.tsv"
tail -n +4 tests/sql/correctness/ssb/result/q2.1.result > "$RUN/expected.tsv"
diff -u "$RUN/expected.tsv" "$RUN/default.tsv"
diff -u "$RUN/expected.tsv" "$RUN/threshold3.tsv"
wc -l "$RUN/default.tsv" "$RUN/threshold3.tsv"
```

两组都应与仓库预期一致，各 280 行。`time` 包含 JVM 启动、网络和取完结果的时间。
诊断耗时可先各预热一次，再重复运行，记录构建模式、版本、数据集、执行计划和多次测量值。
阈值 3 只用于对照，不保证更快。也可检查 [Q2.2](../../../tests/sql/correctness/ssb/sql/q2.2.sql)
和 [Q3.1](../../../tests/sql/correctness/ssb/sql/q3.1.sql)，记得换用相应的预期文件和输出路径。

## 6. 停服和撤销注册

等查询结束，在原终端只停止本次启动的进程。保留 `$RUN` 里的配置、计划和日志以便复查。

```bash
kill -TERM "$fe_pid" "$be1_pid" "$be2_pid" "$be3_pid"
wait "$fe_pid" "$be1_pid" "$be2_pid" "$be3_pid"
```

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

## Linux 容器部署

要在 Apple Silicon 的 Docker Desktop 中运行 Linux/arm64 的 FE 和 BE，可用这一节。先确认 18040 端口空闲。
新开一个 Bash 会话，执行第 1 节的环境准备和 CLI 提取，跳过 macOS 编译。第 2 节使用默认的共享 Docker 网络。
以下构建取 `HEAD` 的归档，不包含未提交的修改。归档没有 Git 元数据，需要显式传入源码 SHA 和构建身份。

```bash
REV=$(cat "$RUN/revision")
version=$(awk -F'"' '/^channel = / {print $2}' rust-toolchain.toml)
image="rust:$version-bookworm"
stack="ssb-$(openssl rand -hex 6)"
mkdir -p "$RUN/src" "$RUN/linux"
git archive "$REV" | tar -xf - -C "$RUN/src"
docker volume create "$stack-build"
docker run --rm -w /src -v "$RUN/src:/src:ro" -v "$stack-build:/build" \
  -v "$RUN/linux:/out" -e CARGO_TARGET_DIR=/build/target -e CARGO_HOME=/build/cargo \
  -e NOVAROCKS_NATIVE_BUILD_IDENTITY="$REV" -e NOVAROCKS_SOURCE_COMMIT="$REV" \
  "$image" bash -ec '
    rustc -Vv
    cargo build --locked --release -j 2 -p novarocks-server --bin novarocks
    cp /build/target/release/novarocks /out/novarocks
    /out/novarocks --build-info > /out/build-info.json
  '
```

核对 `rustc -Vv` 的 host。使用第 2、3 节准备数据和角色文件，接着用以下命令替换容器内的路径、
公告地址和发现入口。REST 和 MinIO 也要用 Docker 网络内的地址，宿主终端的 `REST` 保持不变。

```bash
for role in fe be1 be2 be3; do
  cat > "$RUN/$role/node.properties" <<EOF
node.environment=ssb_manual
node.id=ssb-$role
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

回到第 4 节最后一个代码块检查集群，再执行第 5 节。以下命令替换第 6 节的 `kill` 和 `wait`。
最后仍需按第 6 节撤销注册。构建卷只存放本次构建缓存，确认无需复用后可用 `docker volume rm "$stack-build"` 删除。

```bash
docker stop -t 60 "$stack-fe" "$stack-be1" "$stack-be2" "$stack-be3"
for role in fe be1 be2 be3; do
  docker logs "$stack-$role" > "$RUN/$role.log" 2>&1
  docker rm "$stack-$role"
done
```
