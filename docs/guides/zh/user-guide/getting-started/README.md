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

# 第一次运行 NovaRocks

[用户手册](../README.md) · [连接工具](../clients/README.md)

在本机编译一个程序，用它同时启动一个协调节点（FE）和一个计算节点（BE），再对三笔销售额分组。只用内联数据，不需要 Docker、外部 Catalog 或存储凭据。单进程 `all-in-one` 仅供试用和测试。生产部署请[分开启动各角色](../README.md#部署集群)。

## 1. 准备源码和客户端

以下命令使用 Bash。准备 Git、curl、OpenSSL、JDK 21 和 [rustup](https://rustup.rs/)。Ubuntu 24.04 可执行以下命令安装系统依赖。

```bash
sudo apt-get update
sudo apt-get install -y git curl openssl openjdk-21-jdk build-essential clang cmake libclang-dev libssl-dev pkg-config
```

macOS 使用 Xcode Command Line Tools 和 Homebrew。已有编译工具可跳过第一行，安装完成后再执行余下命令。

```bash
xcode-select --install
brew install cmake pkg-config openssl@3 openjdk@21
export PATH="$(brew --prefix openjdk@21)/bin:$PATH"
java -version
```

终端二也需要能执行 `java -version`。已取得源码的读者直接在仓库根目录继续。

```bash
git clone https://github.com/NovaRocks/NovaRocks.git
cd NovaRocks
```

在终端一执行以下命令。仓库的[工具链文件](../../../../../rust-toolchain.toml)选择 Rust 版本。指定构建目录，确保后续命令使用刚编译的程序。

```bash
git rev-parse HEAD
rustup show
cargo build --locked -p novarocks-server --bin novarocks --target-dir "$PWD/target"
BIN="$PWD/target/debug/novarocks"
"$BIN" --build-info
mkdir -p logs/experiments
```

## 2. 创建两个角色目录

在终端一执行以下命令。保留输出的 `RUN` 路径和这个终端，后续部署会复用它们。两个节点共享环境名和一次生成的内部密钥，节点 ID 和数据目录各自独立。单引号包裹的 `'EOF'` 保留环境变量引用，启动时两个角色通过 `secrets.toml` 读取密钥。

```bash
umask 077
RUN=$(mktemp -d "$PWD/logs/experiments/quick-XXXXXXXX")
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=$(openssl rand -hex 32)
for role in fe be1; do
  mkdir -p "$RUN/$role" "$RUN/data/$role"
  cat > "$RUN/$role/secrets.toml" <<'EOF'
[env]
secrets-provider.name = "env"
EOF
done

cat > "$RUN/fe/node.properties" <<EOF
node.environment=demo
node.id=demo-fe
node.data-dir=$RUN/data/fe
node.internal-address=127.0.0.1
node.bind-ip=127.0.0.1
EOF
cat > "$RUN/fe/config.properties" <<'EOF'
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=18040
discovery.uri=http://127.0.0.1:18040
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
EOF

cat > "$RUN/be1/node.properties" <<EOF
node.environment=demo
node.id=demo-be1
node.data-dir=$RUN/data/be1
node.internal-address=127.0.0.1
node.bind-ip=127.0.0.1
EOF
cat > "$RUN/be1/config.properties" <<'EOF'
coordinator=false
http-server.http.port=18041
discovery.uri=http://127.0.0.1:18040
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
EOF
echo "$RUN"
```

`node.bind-ip` 限制本机监听，`node.internal-address` 是节点通告的地址。FE 的 HTTP 端口 18040 供 SQL、管理和发现共用，BE 通过 `discovery.uri` 找到 FE。BE HTTP、Data RPC、Control RPC 分别使用 18041、9080、9081。确认这四个端口空闲。保留空的静态 Catalog 集合，省略默认 `catalog/` 目录即可。不要把带 `lake.properties` 的示例目录复制进来。

## 3. 启动服务

```bash
"$BIN" all-in-one --coordinator-etc-dir "$RUN/fe" --worker-etc-dir "$RUN/be1"
```

等到日志分别出现 `NOVAROCKS_READY role=coordinator` 和 `NOVAROCKS_READY role=worker`。如果出现端口冲突，先确认原服务的用途。改动 FE 端口时也要同步改两份发现地址和下方客户端。

## 4. 执行查询

在终端二下载 [Trino CLI 484](https://github.com/trinodb/trino/releases/tag/484)。已有该版本时，直接把 `CLI` 设为它的绝对路径。

```bash
CLI=$(mktemp -d)/trino
curl -fL https://github.com/trinodb/trino/releases/download/484/trino-cli-484 -o "$CLI"
chmod +x "$CLI"
"$CLI" --version
FE=http://127.0.0.1:18040
"$CLI" --server "$FE" --user root --execute 'SELECT 1'
"$CLI" --server "$FE" --user root
```

第一条查询返回数值 1。最后一条命令进入交互提示符，粘贴以下 SQL。

<!-- example:first-query -->

```sql
SELECT region, sum(amount) AS revenue
FROM (VALUES ('Asia', 100), ('Europe', 200), ('Asia', 300)) AS sales(region, amount)
GROUP BY region
ORDER BY region;
```

| region | revenue |
|---|---:|
| Asia | 400 |
| Europe | 200 |

Asia 的两笔销售额是 100 和 300。结果正确说明查询及客户端取数路径可用，尚未检查外部存储权限。连接报错时见[客户端排障](../clients/README.md)。

想继续练习 SQL，可以先保持 CLI 打开。用同样三笔交易比较 [WHERE 和 HAVING](../sql-statements/select.md)，再看[连接后总额为什么会变大](../sql-statements/join.md#为什么总额从-600-变成了-1000)。还可以直接完成一份[月度销售报表](../sql-statements/monthly-sales.md)。练习结束后按下一节停机。

## 5. 停止与下一步

在 CLI 中输入 `quit`，回到终端一按 Ctrl+C，等待命令退出。用 `lsof -nP -iTCP:18040 -sTCP:LISTEN` 检查 FE 已停止监听，另外三个端口也应释放。保留临时目录，按目标继续。

- [部署独立进程](../deployment/README.md)会复用这两个目录，再增加两台 BE。
- [写入第一张 Iceberg 表](first-iceberg-table.md)会增加 Catalog，演示追加和快照读取。
- [本机测试和排障](local-testing.md)说明怎样使用仓库自带的角色示例及其端口。
