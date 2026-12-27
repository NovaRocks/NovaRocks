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

构建和安装后选一条路径。接入业务端使用[四台主机启用密码与加密](#四台主机启用密码与加密)，需要已有的湖与证书。只打算在隔离网络先做无湖实验，跳到[分别生成四份角色目录](#分别生成四份角色目录)。两条路径不要在同一目录叠加。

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
tar -C docs/guides/zh/user-guide/security -czf "$OUT/security-example.tar.gz" security-example
(cd "$OUT" && sha256sum server.tar.gz security-example.tar.gz >server.sha256)
```

程序包只提供程序，第二个包单独取自同一提交的 `docs/guides/zh/user-guide/security/security-example/`。保存构建提交、校验值与 `node_version`。分发账户须已获四台机器的 SSH 和安装权限。用已核实的 SSH 目标，遇到主机密钥变化先停止。以下向每台机器家目录中的全新子目录传包，已有同名目录则先换名。

```bash
for h in 10.0.0.10 10.0.0.11 10.0.0.12 10.0.0.13; do
  ssh "$h" 'umask 077; mkdir nr-install'
  scp "$OUT/server.tar.gz" "$OUT/security-example.tar.gz" "$OUT/server.sha256" "$h:nr-install/"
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
sudo -u novarocks tar -xzf - --no-same-owner -C /etc/novarocks <security-example.tar.gz
sudo -iu novarocks
```

## 四台主机启用密码与加密

四台都用 HTTPS 8443 代替上表的 HTTP，关闭明文入口，Data 和 Control 端口不变，启用[内部自动 TLS](../security/internal-communication.md#worker-公告入口和-https-信任)。为四个公开名称 `orders-fe.example.org`、`orders-be1.example.org`、`orders-be2.example.org`、`orders-be3.example.org` 分别配置 DNS，指向表中的实际地址。每台机器装一份含对应 DNS SAN 的[证书链和私钥](../security/cluster-tls.md#准备公开证书)。SQL 客户端只需访问 FE，管理网还需直达每台 BE。限制 8443 的来源，包括公开的状态探针。

### 交付凭据和角色目录

在装有 Python 3 和 OpenSSL 的可信管理机的交互终端一次性生成部署秘密和登录文件。准备七个独立的强密码，按提示输入。用秘密管理服务把密码分别交给对应用户。不要记录输入、打开 shell 跟踪或把凭据提交到仓库。

```bash
set -euo pipefail
umask 077
D=$(mktemp -d)
cd "$D"
openssl rand -hex 32 >shared
cat >groups <<'GROUPS'
analysts:alice
auditors:bob
loaders:etl
jobs:scheduler
observers:monitor
operators:ops
routing:gateway_monitor
GROUPS
python3 - <<'PY'
import getpass, hashlib, secrets
from pathlib import Path
with open("passwords", "x") as out:
    for line in Path("groups").read_text().splitlines():
        user = line.split(":")[1]
        password = getpass.getpass(user + ": ")
        if not password or password != getpass.getpass("Repeat: "):
            raise SystemExit("Missing password or mismatch")
        salt = secrets.token_bytes(16)
        digest = hashlib.pbkdf2_hmac("sha1", password.encode(), salt, 10000)
        print(f"{user}:10000:{salt.hex()}:{digest.hex()}", file=out)
PY
```

将 `shared`、`groups`、`passwords` 这三份相同的文件和各自的 `public.pem`、`s3-key`、`s3-secret` 通过受保护的文件分发服务交付到每台主机的 `/var/lib/novarocks/credentials/`。目录权限 0700，文件 0600，属主 novarocks。S3 的两份文件分别只含该角色的访问键和秘密键，每份一行。为四个角色分别授予所需的元数据、数据文件和写入权限。示例使用已有的 HTTPS REST 服务，限受信网络中的节点访问，服务端允许这些节点直接请求。若要求 OAuth，先按 [REST 认证](../configuration/connector-keys.md#rest-认证路由与发布)在各角色配置，不把令牌写进 URI。

每台以 novarocks 在 Bash 中运行一次。按表输入角色。全新目录下 FE 从 `fe/` 复制一份，三个 BE 各自从 `be/` 复制一份。保留各自的 `catalog/` 和 `novarocks/catalog-extensions/`。

```bash
set -euo pipefail
umask 077
read -rp 'Role (fe/be1/be2/be3): ' ROLE
case "$ROLE" in
  fe)  TEMPLATE=fe; NR_BIND_IP=10.0.0.10 ;;
  be1) TEMPLATE=be; NR_BIND_IP=10.0.0.11 ;;
  be2) TEMPLATE=be; NR_BIND_IP=10.0.0.12 ;;
  be3) TEMPLATE=be; NR_BIND_IP=10.0.0.13 ;;
  *) exit 1 ;;
esac
ETC=/etc/novarocks/$ROLE
mkdir "$ETC"
cp -R "/etc/novarocks/security-example/$TEMPLATE/." "$ETC/"
```

保留终端，按实际地址、REST 基址、仓库标识和 S3 端点调整下段。`NR_WAREHOUSE` 取该 REST 服务识别的名字或位置。四份目录指向同一湖，模板使用 `us-east-1` 和路径式 S3 寻址，若需改动则同步修改四份 `catalog/lake.properties`。不要将两个服务的凭据放在地址中。

```bash
set -euo pipefail
set +x
umask 077
L=/opt/novarocks/bin/launcher
C=/var/lib/novarocks/credentials
export NR_BIND_IP
export NR_NODE_ADDRESS="${NR_BIND_IP//./-}.ip"
export NR_NODE_ID="orders-$ROLE"
export NR_DATA_DIR="/var/lib/novarocks/$ROLE"
export NR_DISCOVERY_URI=https://10.0.0.10:8443
export NR_PUBLIC_PEM="$C/public.pem" NR_PASSWORDS="$C/passwords" NR_GROUPS="$C/groups"
export NR_SYSTEM_RULES="$ETC/system.json" NR_LAKE_RULES="$ETC/lake.json"
export NR_REST_URI=https://rest.example.org
export NR_WAREHOUSE=orders
export NR_S3_ENDPOINT=https://s3.example.org
mkdir -p "$NR_DATA_DIR"
for f in shared groups passwords public.pem s3-key s3-secret; do
  test -s "$C/$f"
done
NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=$(<"$C/shared")
NR_S3_KEY=$(<"$C/s3-key")
NR_S3_SECRET=$(<"$C/s3-secret")
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET NR_S3_KEY NR_S3_SECRET
"$L" run --etc-dir "$ETC" --print-config --format json |
  jq -e '.schema_version == 2 and .outcome == "prepared"'
```

`node.environment` 在四份目录中都是 `analytics`。`novarocks.properties` 显式批准从上述环境变量公开节点 ID、公布地址和绑定 IP，三项不得含秘密。FE 的公布名为 `10-0-0-10.ip`。BE 的发现地址使用 FE 原始 IP。系统规则 `system.json` 每台加载，实例规则 `lake.json` 只交给 FE。BE 仍须设置 `NR_LAKE_RULES` 供展开同名目录配置，无需该文件。

### 启动并逐台检查

四次预览都成功后，先在 FE 运行，等本次进程出现 `NOVAROCKS_READY`，再依次启动 be1、be2、be3。每次都保留原环境。用服务管理器时也要在启动前注入上述值，前台命令为 `"$L" run --etc-dir "$ETC"`。同一台只选一种启动方式。

```bash
"$L" start --etc-dir "$ETC"
"$L" status --etc-dir "$ETC"
tail -n 20 "$NR_DATA_DIR/var/log/launcher.log"
```

在独立管理终端准备签发这四份证书的 CA 文件，以下示例放在当前目录。`curl` 会提示输入 `monitor` 的密码。每加入一台 BE 都检查一次成员，最终应有三个不同的节点和进程，身份核实与可放置均为 true。再等一轮公告复查，确认清单保持有效，并逐台读取指标。

```bash
set -euo pipefail
CA="$PWD/ca.pem"
FE=https://orders-fe.example.org:8443
curl --noproxy '*' --cacert "$CA" -fsS "$FE/v1/info" | jq '.starting'
curl --noproxy '*' --cacert "$CA" -fsS -u monitor "$FE/novarocks/v1/workers" |
  jq '.workers[] | {node_id,process_id,endpoint,control_endpoint,identity_verified,eligible}'
for role in fe be1 be2 be3; do
  curl --noproxy '*' --cacert "$CA" -fsS -u monitor -o /dev/null \
    -w "$role metrics %{http_code}\n" "https://orders-$role.example.org:8443/metrics"
done
```

每个指标请求应返回 200。改用 `ops` 读取应为 403。预览不会验证远端连接，`starting=false` 也不能证明湖可用。若清单不全，先检查每台的 `server.log`、证书名称、公告、时间同步、RPC 和目录一致性，再查[启动与请求故障](../security/README.md#启动与请求故障)。

### 用外部客户端读取订单

在独立的客户端主机准备官方 Trino CLI 484（命令名 `trino`）、JDBC 484（当前目录 `trino-jdbc-484.jar`）、JDK 25 和 `ca.pem`。替换公开域名。先让 `etl` 在空仓库初始化数据。每次调用均在终端输入对应密码，切勿把它写进命令、URL 或日志。

```bash
set -euo pipefail
unset TRINO_PASSWORD
CA="$PWD/ca.pem"
FE=https://orders-fe.example.org:8443
orders_sql() {
  trino --server "$FE" --truststore-path "$CA" --user "$1" --password --execute "$2"
}
orders_sql etl 'CREATE SCHEMA lake.sales'
orders_sql etl 'CREATE TABLE lake.sales.orders (id BIGINT, region VARCHAR, amount BIGINT, phone VARCHAR)'
orders_sql etl "INSERT INTO lake.sales.orders VALUES (1,'east',10,'1234'),(2,'west',20,'5678'),(3,NULL,30,'9999')"
orders_sql etl 'CREATE SCHEMA lake.demo'
orders_sql etl 'CREATE TABLE lake.demo.pages (id BIGINT)'
rows=$(printf '(%d),' {1..64})
orders_sql etl "INSERT INTO lake.demo.pages VALUES ${rows%,}"
```

用 JDBC 验证连接、读取身份和订单，再取完多页数据。命令在有控制终端的目录运行，保留 CA 和驱动在当前目录。

```bash
cat >ReadOrders.java <<'JAVA'
import java.sql.*;
import java.util.Properties;
class ReadOrders {
    public static void main(String[] args) throws Exception {
        var p = new Properties();
        p.setProperty("user", "alice");
        p.setProperty("password", new String(System.console().readPassword("alice: ")));
        p.setProperty("SSL", "true");
        p.setProperty("SSLTrustStorePath", args[0]);
        p.setProperty("validateConnection", "true");
        try (var c = DriverManager.getConnection("jdbc:trino://orders-fe.example.org:8443", p);
             var s = c.createStatement()) {
            try (var r = s.executeQuery("SELECT current_user, current_groups(), id, region, amount, phone FROM lake.sales.orders")) {
                while (r.next()) {
                    for (int i = 1; i <= 6; i++) System.out.println(r.getString(i));
                }
            }
            try (var r = s.executeQuery("SELECT id, rpad('', 65536, 'x') FROM lake.demo.pages ORDER BY id")) {
                int n = 0;
                while (r.next()) {
                    if (r.getLong(1) != ++n || !r.getString(2).equals("x".repeat(65536)))
                        throw new AssertionError("Unexpected row");
                }
                if (n != 64) throw new AssertionError("Incomplete result");
                System.out.println(n);
            }
        }
    }
}
JAVA
java --class-path trino-jdbc-484.jar ReadOrders.java "$CA"
```

用 CLI 复查。`alice` 应属于 `analysts`，只读到 `(1,east,10,****)`，`bob` 能读到三条原始记录。最后一条应按序输出 64 行，用 Python 3 逐行核对内容。若缺行、缺页或中断，按原查询 ID 查 FE 终态。

```bash
orders_sql alice 'SELECT current_user, current_groups()'
orders_sql alice 'SELECT * FROM lake.sales.orders ORDER BY id'
orders_sql bob 'SELECT * FROM lake.sales.orders ORDER BY id'
(
  set +x
  read -rsp 'alice: ' TRINO_PASSWORD
  printf '\n' >&2
  export TRINO_PASSWORD
  trino --server "$FE" --truststore-path "$CA" --user alice --password --output-format CSV \
    --execute "SELECT id, rpad('',65536,'x') FROM lake.demo.pages ORDER BY id"
) | python3 -c '
import csv, sys
n = 0
for n, row in enumerate(csv.reader(sys.stdin), 1):
    if row != [str(n), "x" * 65536]:
        raise SystemExit("Unexpected row")
if n != 64:
    raise SystemExit("Incomplete result")
print(n)
'
```

继续核对[订单披露与刷新](../security/access.md#从订单到区域汇总)、[授权下线与恢复](../administration/lifecycle.md#在加密部署中替换节点)或[网关切换](../administration/disposable-frontend.md#用-gateway-23-核对蓝绿切换)。仅在专用空仓库演练后，由 `etl` 先删除本次创建的物化视图，再删除 `lake.demo.pages`、`lake.sales.orders` 及两个空 schema。按[停机顺序](../administration/lifecycle.md#启停顺序)在各角色原终端执行 `"$L" stop --etc-dir "$ETC"`，确认进程和监听退出，撤销临时凭据并清理受保护文件。重启已有部署时恢复 `ROLE`、`NR_BIND_IP`、`ETC`，重新注入环境并预览，不再执行创建目录或初始化数据的步骤。加密部署到此结束。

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
