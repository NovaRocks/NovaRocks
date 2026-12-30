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

# 部署独立的 FE 和 BE

[用户手册](../README.md) · [Linux 容器](containers.md) · [客户端](../clients/README.md) · [四台主机启用密码与加密](linux-cluster.md#四台主机启用密码与加密)

**直接在四台空白主机部署**　从[Linux 四机手册](linux-cluster.md)开始，含打包、四份角色目录、装湖、读表与停机。

先在一台机器验证两个独立进程，再按需要增加计算节点。生产拓扑为 1 FE + N BE。下面的回环地址与自报身份只适合本机，跨机时请按[多机部署](#多机部署)调整。准备 Bash、curl、jq 和客户端，全程无需数据湖。

部署前先[按共享范围计算资源](sizing.md)，尤其是同机启动四个进程时。

准备接管现有业务时，先按[上线检查与回退演练](cutover.md)核对身份、写入交接和下游续读。

## 构建与安装

从这里开始的读者先完成[构建环境和源码准备](../getting-started/README.md#1-准备源码和客户端)，然后在仓库根目录构建 release。按[完整的两份角色配置](../getting-started/README.md#2-创建两个角色目录)创建 `RUN`、密钥、FE 和 BE1，跳过单进程启动。

```bash
cargo build --locked --release -p novarocks-server --bin novarocks --target-dir "$PWD/target"
BIN="$PWD/target/release/novarocks"
"$BIN" --build-info
mkdir -p logs/experiments
```

从快速入门继续的读者先按 Ctrl+C 停止组合进程。在原终端保留 `RUN`、密钥和 `BIN`，本机验证可以沿用 dev 程序。两条路线从这里汇合。

```bash
mkdir -p "$RUN/install"
tools/package-server.sh --binary "$BIN" --output "$RUN/server.tar.gz"
tar -xzf "$RUN/server.tar.gz" -C "$RUN/install"
L="$RUN/install/bin/launcher"
FE=http://127.0.0.1:18040
tar -tzf "$RUN/server.tar.gz"
"$L" --build-info
```

安装根下有 `LICENSE.txt`、`bin/novarocks` 和指向它的 `bin/launcher` 软链接。若源码提供 `NOTICE`，包中也会包含它。配置、数据和凭据独立于安装包。所有机器核对同一 `node_version`。升级时重新预检目录，不能只替换配置文件名。

## 启动两个进程

运行预检，确认以下两个结果都为 `true`。预检会解析目录、密钥和参数。是否能监听端口和发现节点要到启动后才能判断。

```bash
for role in fe be1; do
  "$L" run --etc-dir "$RUN/$role" --print-config --format json |
    jq -e '.outcome == "prepared" and .schema_version == 2'
done
```

先启动 FE。确认 `/v1/info` 返回本机 FE 的身份，再启动 BE。以下使用后台方式，`start` 输出 PID 时服务可能仍在初始化。

```bash
"$L" start --etc-dir "$RUN/fe"
curl -fsS --retry 20 --retry-connrefused --retry-delay 1 "$FE/v1/info"
"$L" start --etc-dir "$RUN/be1"
```

如需前台运行，分别在两个继承相同密钥的终端用 `"$L" run --etc-dir "$RUN/fe"` 和 `"$L" run --etc-dir "$RUN/be1"` 替换两次 `start`，顺序不变。后台日志在 `$RUN/data/<角色>/var/log/`，见[进程与日志管理](../administration/launcher.md#管理进程)。

等几秒，检查成员。

```bash
curl -fsS "$FE/cluster-readyz"
curl -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/workers" |
  jq '.workers[] | {node_id,process_id,control_endpoint,identity_verified,eligible}'
```

第一个合格节点到达后，`/cluster-readyz` 已可返回 HTTP 200。此时应仅看到 `demo-be1`，其 `identity_verified` 和 `eligible` 均为 true。服务能接收查询并不代表预期的三个节点已经到齐。在客户端终端重跑[三笔销售额](../getting-started/README.md#4-执行查询)，应返回 Asia 400 和 Europe 200。

## 扩至三个 BE

同一主机上的端口、数据目录和节点 ID 必须分开。每个 BE 各有自己的 HTTP、Data 和 Control 监听。以下使用入门的端口和环境名。若已自定义 FE 地址或环境名，请相应修改下文。未加引号的 `EOF` 允许替换节点名和端口，密钥前的反斜杠会保留环境变量引用。已有 Catalog 时还需[逐个安装定义和访问凭据](../configuration/catalogs.md)。

| 节点 | HTTP | Data | Control | 数据目录 |
|---|---:|---:|---:|---|
| demo-fe | 18040 | — | — | `$RUN/data/fe` |
| demo-be1 | 18041 | 9080 | 9081 | `$RUN/data/be1` |
| demo-be2 | 18042 | 19082 | 19182 | `$RUN/data/be2` |
| demo-be3 | 18043 | 19083 | 19183 | `$RUN/data/be3` |

```bash
for i in 2 3; do
  role="be$i"
  mkdir -p "$RUN/$role" "$RUN/data/$role"
  cp "$RUN/be1/secrets.toml" "$RUN/$role/"
  cat > "$RUN/$role/node.properties" <<EOF
node.environment=demo
node.id=demo-$role
node.data-dir=$RUN/data/$role
node.internal-address=127.0.0.1
node.bind-ip=127.0.0.1
EOF
  cat > "$RUN/$role/config.properties" <<EOF
coordinator=false
http-server.http.port=1804$i
discovery.uri=http://127.0.0.1:18040
internal-communication.shared-secret=\${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
EOF

  cat > "$RUN/$role/novarocks.properties" <<EOF
novarocks.internal-communication.port=$((19080+i))
novarocks.internal-communication.control-port=$((19180+i))
EOF
done
```

确认两个目录已经生成。已有 Catalog 时先同步定义及本机凭据，再预检并逐个启动。

```bash
for role in be2 be3; do
  "$L" run --etc-dir "$RUN/$role" --print-config --format json |
    jq -e '.outcome == "prepared"' || break
  "$L" start --etc-dir "$RUN/$role" || break
done
```

重复上面的成员检查，对照三行的节点名、进程 UUID 和 Control 地址。每次进程重启会产生新的 UUID。在 CLI 中运行以下查询，应有一个协调节点和三个计算节点。以管理接口的 `eligible` 确认新查询的放置资格。

```sql
SELECT node_id, coordinator, state FROM system.runtime.nodes ORDER BY node_id;
```

## 多机部署

同一平台可以分发同一份归档。分别在 FE 主机和三台 BE 主机解包，部署各自的角色目录。以下以可信内网为例。

1. FE 主机用 `10.0.0.10`，BE 主机依次用 `10.0.0.11` 至 `10.0.0.13`。每台的 `node.bind-ip` 填本机监听 IP，`node.internal-address` 填同伴可达的本机 IP 或 DNS 名。数据根改为本机可写绝对路径，例如 `/var/lib/novarocks`。
2. 各 BE 将 `discovery.uri` 改为 FE 主监听地址。明文内网示例为 `http://10.0.0.10:18040`。FE 不依靠这一键发现自己。逐机安装同一环境名、共享密钥及一致的[内部信任与 TLS 配置](../security/internal-communication.md)。启用 HTTPS 时同步更换协议、端口、证书和客户端信任。
3. 允许客户端和 BE 访问 FE 主监听，允许 FE 和 BE 按需访问各 BE 的 Control、Data 和管理端口，核对 BE 间数据交换的双向可达性。管理和内部端口只向必要的网络开放。跨机暴露 SQL 前先配置[客户端认证](../security/README.md#客户端身份与主监听)。
4. 在各主机用实际目录重新预检，按上述顺序启动。将检查命令的回环地址换成实际入口。逐行核实节点，再访问真实表确认所有参与角色能访问存储。

### 部署外部认证

在 FE 和每台受保护的 BE 分别安装[LDAP 登录](../security/README.md#ldap-登录)或[JWT 验签](../security/README.md#bearer-jwt-与撤钥)配置。先用 `bin/launcher run --etc-dir <角色目录> --print-config --format json` 检查生效模板、文件及来源。预览不会连接目录或拉取远程公钥。开通每个角色到目录、转介目标和签发方的出站访问，安装对应 CA，再启动角色。逐台检查就绪、受保护的管理读和拒绝响应，最后在 FE 验证 SQL 用户和组。登录插件里的目录组只控制登录资格。权限和资源组使用的用户组由[组来源](../security/README.md#从-ldap-取得用户组)提供。节点公告继续使用部署凭据。

## 连接或节点异常

[检查成员和读表](../administration/cluster.md)时，先核对[请求身份](../security/README.md)。只有部分 BE 合格时，按[节点缺席演练](../administration/README.md#演练一个计算节点缺席)区分进程存活、集群就绪和成员资格。[角色配置详解](../configuration/roles.md)列出不同主机的参数示例。

## 核对一次部署是否完成

| 检查 | 合格条件 |
|---|---|
| 预检 | 对每份角色目录用实际要启动的二进制运行[预检](../configuration/lookup.md#发布静态改动)，每份都返回 `prepared` |
| 进程 | 在各自的安装目录核对 launcher 状态、日志里的进程 ID 和实际绑定端口 |
| 集群 | 核对预期安装名和每个 BE 的执行资格。FE 就绪后仍需逐个检查 |
| SQL | CLI 查询得到预期结果，HTTP 客户端成功消费终页 |
| 外部表 | 计划使用外部 Catalog 时，从预期的数据文件读取真实列。需要写入时，再用独占 Schema 验证一次追加和清理 |

预期 BE 数量没有恢复、探针不一致或常量查询成功但读表失败时，按[节点与查询排障](../administration/troubleshooting.md)逐项核实。

## 正常停机

先停止向 FE 转发新连接，在各自所在的主机执行停止命令。本机示例在原终端运行。只启动一个 BE 时省略 be2 和 be3。

```bash
"$L" stop --etc-dir "$RUN/fe"
for role in be1 be2 be3; do
  "$L" stop --etc-dir "$RUN/$role"
done
```

`stop` 等待实例退出。用 `"$L" status --etc-dir "$RUN/fe"` 复核，已停时输出 `Not running`，退出码为 3。保留工作目录，逐个核对角色的状态和端口，并检查[退出日志中的超时标记](../administration/lifecycle.md#退出码是-0还需要看什么)。详见[排空顺序与期限](../administration/lifecycle.md#启停顺序)。
