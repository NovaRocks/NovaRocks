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

# 从源码部署四台 Linux 主机

[部署入口](README.md) · [资源计算](sizing.md) · [安全设置](../security/README.md)

适用于四台独立的 Ubuntu 24.04 x86_64 主机。用同一份程序启动 1 个 coordinator（FE）和 3 个 worker（BE）。无需准备试用目录。先建隔离的验证网络，再接入已有 REST Catalog 和 S3 兼容存储。下文的明文端口和客户端自报用户仅限受信实验网，不能暴露到公共网络。

## 主机和通信方向

用实际值替换整页地址，包括发现地址。例中的主机名供运维辨认，内部通信直接用可路由的 IP。需要 DNS 时，在所有节点双向验证名称解析、路由和证书中的主机名。

| 主机 | ROLE | 监听与公布 IP | HTTP | Data | Control |
|---|---|---|---:|---:|---:|
| orders-fe | fe | 10.0.0.10 | 18040 | — | — |
| orders-be1 | be1 | 10.0.0.11 | 18041 | 9080 | 9081 |
| orders-be2 | be2 | 10.0.0.12 | 18041 | 9080 | 9081 |
| orders-be3 | be3 | 10.0.0.13 | 18041 | 9080 | 9081 |

| 从哪里发起 | 到哪里 | 缺少这条路径时检查什么 |
|---|---|---|
| SQL 客户端、管理员 | FE 主 HTTP | 查询提交、续页、成员与集群状态 |
| 各 BE | FE 主 HTTP | `discovery.uri`、共享秘密、时间同步、代理是否透传公告 |
| 监控和管理员 | 各 BE HTTP | 进程指标与管理访问策略 |
| FE | 每个 BE Control | 身份核验、心跳、Catalog 清单与控制请求 |
| FE | 每个 BE Data | 任务下发、状态与结果 |
| 任意两个 BE 双向 | 对端 Data | Exchange 和运行时过滤器 |
| FE 和每个 BE | REST、对象存储实际端口 | 分别验证 DNS、CA 信任、授权和存储路径 |

只向需要的发起方开放对应端口。`node.bind-ip` 是本地监听地址，`node.internal-address` 用于其他角色回连。跨 NAT 要逐一映射 Data、Control 的公布端口。不能宣告回环地址或通配地址。需要加密时按[内部通信与信任](../security/internal-communication.md)在所有节点统一配置，发现地址也使用 HTTPS。客户端认证、内部共享秘密和外部存储凭据各自独立，实验中的 root 头不能代替[客户端认证](../security/README.md)。

## 在构建机制作同版包

使用与运行节点匹配的系统和架构，普通用户运行 Bash。构建机可以是其中一台。预留源码、编译产物和安装包空间。以下以新目录、新工具链为例。已有 rustup 时跳过安装程序，仍在仓库内运行 rustup show。

```bash
set -euo pipefail
test "$(uname -m)" = x86_64
sudo apt-get update
sudo apt-get install -y git curl jq ca-certificates openssl build-essential clang cmake libclang-dev libssl-dev pkg-config openssh-client
git clone https://github.com/NovaRocks/NovaRocks.git
cd NovaRocks
git rev-parse HEAD
if ! command -v rustup >/dev/null; then
  INIT=$(mktemp)
  curl -fsSL "$(jq -r .rustup.url tools/dev/linux-env.inputs.json)" -o "$INIT"
  printf '%s  %s\n' "$(jq -r .rustup.sha256 tools/dev/linux-env.inputs.json)" "$INIT" | sha256sum --check
  chmod 700 "$INIT"
  "$INIT" -y --default-toolchain none
  . "$HOME/.cargo/env"
fi
rustup show
cargo build --locked --release -p novarocks-server --bin novarocks --target-dir "$PWD/target"
BIN="$PWD/target/release/novarocks"
"$BIN" --build-info
OUT=$(mktemp -d)
tools/package-server.sh --binary "$BIN" --output "$OUT/server.tar.gz"
(cd "$OUT" && sha256sum server.tar.gz >server.sha256)
```

保存构建提交、校验值与 `node_version`。分发账户须已获四台机器的 SSH 和安装权限。用已核实的 SSH 目标，遇到主机密钥变化先停止。以下向每台机器家目录中的全新子目录传包，已有同名目录则先换名。

```bash
for h in 10.0.0.10 10.0.0.11 10.0.0.12 10.0.0.13; do
  ssh "$h" 'umask 077; mkdir nr-install'
  scp "$OUT/server.tar.gz" "$OUT/server.sha256" "$h:nr-install/"
done
```

在每台主机以安装账户执行。空白系统上创建独立服务账户，不让它改写安装包。已部署过时先查[替换和回退](../administration/lifecycle.md)，不要覆盖正在运行的程序。

```bash
set -eu
cd "$HOME/nr-install"
test "$(uname -m)" = x86_64
sha256sum -c server.sha256
sudo apt-get update
sudo apt-get install -y ca-certificates curl jq openssl libssl3t64
sudo useradd --system --create-home --home-dir /var/lib/novarocks --shell /bin/bash novarocks
sudo mkdir /opt/novarocks
sudo tar -xzf server.tar.gz --no-same-owner -C /opt/novarocks
sudo install -d -m 0700 -o novarocks -g novarocks /etc/novarocks /var/lib/novarocks
sudo -u novarocks /opt/novarocks/bin/launcher --build-info
sudo -iu novarocks
```

## 分别生成四份角色目录

以下均在各自主机的 novarocks 用户终端运行。用主机表给 ROLE 赋值，例如 FE 用 `ROLE=fe`，其余分别用 `ROLE=be1`、`ROLE=be2` 和 `ROLE=be3`。按[独立主机预算](sizing.md#一台-fe-和三台独立-be)调整以下内存与线程值。每台只执行一次，保留这个终端。

```bash
set -eu
umask 077
case "$ROLE" in
  fe)  IP=10.0.0.10; HTTP=18040; COORD=true ;;
  be1) IP=10.0.0.11; HTTP=18041; COORD=false ;;
  be2) IP=10.0.0.12; HTTP=18041; COORD=false ;;
  be3) IP=10.0.0.13; HTTP=18041; COORD=false ;;
  *) exit 2 ;;
esac
ETC=/etc/novarocks/$ROLE
DATA=/var/lib/novarocks/$ROLE
L=/opt/novarocks/bin/launcher
mkdir -p "$ETC/catalog" "$DATA"
test ! -e "$ETC/node.properties"
cat >"$ETC/node.properties" <<EOF
node.environment=orders
node.id=orders-$ROLE
node.data-dir=$DATA
node.internal-address=$IP
node.bind-ip=$IP
EOF
cat >"$ETC/secrets.toml" <<'EOF'
[env]
secrets-provider.name = "env"
EOF
cat >"$ETC/config.properties" <<EOF
coordinator=$COORD
http-server.http.port=$HTTP
discovery.uri=http://10.0.0.10:18040
catalog.management=static
EOF
cat >>"$ETC/config.properties" <<'EOF'
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
EOF
if [ "$ROLE" = fe ]; then
  cat >>"$ETC/config.properties" <<'EOF'
node-scheduler.include-coordinator=false
query.max-memory=18GB
query.max-total-memory=24GB
EOF
  cat >"$ETC/novarocks.properties" <<'EOF'
novarocks.runtime.mem-limit=10G
novarocks.runtime.coordination-runtime-worker-threads=2
EOF
else
  cat >>"$ETC/config.properties" <<'EOF'
memory.heap-headroom-per-node=25%
query.max-memory-per-node=8GB
EOF
  cat >"$ETC/novarocks.properties" <<'EOF'
novarocks.internal-communication.port=9080
novarocks.internal-communication.control-port=9081
novarocks.runtime.mem-limit=30G
novarocks.runtime.coordination-runtime-worker-threads=2
novarocks.runtime.cache.page-cache-capacity=2147483648
EOF
fi
```

例如 be2 生成 `/etc/novarocks/be2` 下的四个文件，数据与进程状态留在 `/var/lib/novarocks/be2`。回到新终端时先恢复 ROLE、ETC、DATA、L 和本机凭据，不要重新生成文件。

## 先检查身份，再启动

管理员只生成一次高随机共享值，例如在受保护终端用 `openssl rand -hex 32`，经现有秘密管理系统交给四个服务进程。四台必须使用同一个值。以下交互式做法避免把实际值写到配置、命令行和历史。重新登录后重新注入。

```bash
set -o pipefail
read -r -s -p 'Internal secret: ' NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET
printf '\n'
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET
"$L" run --etc-dir "$ETC" --print-config --format json |
  jq -e '.schema_version == 2 and .outcome == "prepared"'
```

四台都通过后，先在 FE 上执行启动命令。再在 be1 执行，检查下方成员表后才启动 be2、be3。每台用自己的 ETC 和 DATA。

```bash
"$L" start --etc-dir "$ETC"
"$L" status --etc-dir "$ETC"
tail -n 20 "$DATA/var/log/launcher.log"
```

以下检查沿用默认授权。若启用[文件规则](../security/access.md#部署两层规则)，把系统插件与规则部署到每个角色，确保每个角色允许监控用户读取系统信息。固定管理身份也要有这项权限。Iceberg 声明保持一致，实例规则文件或取回凭据只需给 FE。预览不会访问远端。正式启动先检查规则，远端失败时先排查服务账号的网络和证书。不要用删除插件配置的方式恢复服务，缺省策略可能扩大权限。

等本次 PID 的 NOVAROCKS_READY，检查 `server.log` 有无角色或监听错误。管理终端使用下列只读检查。FE 的 /v1/info 能通只证明入口可用。

```bash
FE=http://10.0.0.10:18040
curl --noproxy '*' -fsS "$FE/v1/info"
curl --noproxy '*' -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/workers" |
  jq '.workers[] | {node_id,process_id,endpoint,control_endpoint,identity_verified,eligible}'
curl --noproxy '*' -fsS "$FE/cluster-readyz"
```

第一轮应只有 orders-be1，后两台启动后再查到三条互异的进程身份，两个布尔字段均为 true。核对节点与端口映射。就绪探针成功不能代替逐台清点。

## 无湖查询

在可达 FE 的管理终端准备 JDK 21 和 Trino CLI 484。客户端必须能访问后续取页地址。

```bash
sudo apt-get install -y openjdk-21-jre-headless curl
CLI=$(mktemp -d)/trino
curl -fL https://github.com/trinodb/trino/releases/download/484/trino-cli-484 -o "$CLI"
chmod +x "$CLI"
"$CLI" --server "$FE" --user root --execute 'SELECT 1'
"$CLI" --server "$FE" --user root --execute 'SELECT node_id, coordinator, state FROM system.runtime.nodes ORDER BY node_id'
```

第一句为 1。第二句应看到三个 active worker 和一个 active coordinator。无湖时还没有验证存储层和远端交换。

## 各角色接入同一个湖

先按页末顺序停掉服务。准备可写的 Iceberg REST Catalog 和独占的 S3 兼容仓库，以下示例假设 REST 在受信网络内无需额外认证，对象存储使用 us-east-1 和路径式寻址。每个角色在自己的目录安装同名文件，按[实际服务要求](../connectors/iceberg/catalog.md)替换端点、区域与认证方式。所有角色使用一致的表定义与访问目标，各自注入有相应权限的凭据。

```bash
read -r -p 'REST URI: ' NOVAROCKS_ICEBERG_REST_URI
read -r -p 'S3 endpoint: ' AWS_S3_ENDPOINT
read -r -s -p 'S3 access key: ' AWS_S3_ACCESS_KEY_ID
printf '\n'
read -r -s -p 'S3 secret key: ' AWS_S3_SECRET_ACCESS_KEY
printf '\n'
export NOVAROCKS_ICEBERG_REST_URI AWS_S3_ENDPOINT AWS_S3_ACCESS_KEY_ID AWS_S3_SECRET_ACCESS_KEY
cat >"$ETC/catalog/lake.properties" <<'EOF'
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
"$L" run --etc-dir "$ETC" --print-config --format json |
  jq -e '.outcome == "prepared"'
```

重复 FE、be1、be2、be3 的启动和检查。在管理终端运行 `"$CLI" --server "$FE" --user root`。选择全新的独占 Schema 名替换 orders_check。必须确认无同名对象，创建失败时不要继续写入。

```sql
CREATE SCHEMA lake.orders_check;
CREATE TABLE lake.orders_check.sales (id INTEGER, amount INTEGER) WITH (format_version=3);
INSERT INTO lake.orders_check.sales VALUES (1,100),(2,200);
INSERT INTO lake.orders_check.sales VALUES (3,300),(4,400);
INSERT INTO lake.orders_check.sales VALUES (5,500),(6,600);
SELECT count(*),sum(amount) FROM lake.orders_check.sales;
EXPLAIN ANALYZE SELECT id%2 AS shard, sum(amount) FROM lake.orders_check.sales GROUP BY id%2;
```

每次写入 2 行，合计 (6,2100)。按余数分组应有两行，偶数和 1200、奇数和 900。检查 `EXPLAIN ANALYZE` 中的 EDGE GRAPH、hash 分发和各 Task 的 `ExchangeOutput`。本机复核同一批输入时三个发送 Task 各发布两行，合并后最终输出两行。不要把各阶段的发送行数直接相加当成订单数。

到每台 BE 比较本轮 `server.log` 中的 `connector_write_writer_finished`、`query_id` 和 `rows`。本机三个 BE 分别处理过一次两行写入，实际分配可以变化。多个 Task 不等于多台机器。跨机还要结合各机时间范围、日志与网络实测，确认 Data 端口有真实流量。记录主机、角色、版本、进程 ID、引用头与只读查询结果，作为下一次替换节点的基准。

## 清理和正常停机

继续做故障演练时先保留表。结束后只清理本次创建且结论已确认的对象。遇到提交结果未知，先走[提交核对](../connectors/iceberg/lake-publication.md#不确定提交)。

```sql
DROP TABLE lake.orders_check.sales;
DROP SCHEMA lake.orders_check;
```

停止新流量、取完原查询的结果并确认没有未决写入。先在 FE 终端执行，等它排空并退出，再到各 BE 终端执行。第一次配置湖前也用这一顺序。保留目录与日志。

```bash
"$L" stop --etc-dir "$ETC" && (
  rc=0
  "$L" status --etc-dir "$ETC" || rc=$?
  test "$rc" -eq 3
)
```

`status` 打印 `Not running` 并返回 3，最后的 `test` 才成功。若该命令组失败，先停在本机核查进程。即使通过，也要[检查最终超时标记](../administration/lifecycle.md#退出码是-0还需要看什么)、残留进程和仍监听的端口。若只有一个节点需要下线，先看[运行期成员管理](../administration/cluster.md)。

本页的目录、预检、启动、成员变化和读表已在同一台 macOS arm64 主机使用 dev 构建及不同回环端口复核。Linux release 构建、跨机分发、用户权限和网络路径需在目标四机单独验证。

保留初始表继续[替换节点并验证访问权限](../administration/replace-worker.md)。
