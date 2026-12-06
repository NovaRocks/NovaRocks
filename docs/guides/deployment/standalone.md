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

# all-in-one 本地部署

all-in-one 是 `novarocks-server` 的本地组合启动方式：一个进程并发监督完整的
FE 与 BE role runner。它不是第三种 application role，也不提供单配置或 direct-call
快捷路径。它适合本地试用、功能验证和 SQL 回归；生产拓扑仍使用独立 FE 与 BE。

## 编译

```bash
cargo build -p novarocks-server
```

## 准备一对角色配置

使用仓库根目录的 [FE 示例](../../../novarocks-fe.example) 和
[BE 示例](../../../novarocks-be.example)。`config.properties` 中的
`coordinator` 须与命令中的角色一致。两份 `node.properties` 共享一个
`node.environment`，各自声明 `node.id`、通告地址和数据目录。用
`internal-communication.shared-secret` 引用同一部署凭据。

FE 在 `novarocks.properties` 指定本机 SQL 端口 `novarocks.local-client.port`，
`novarocks.local-client.user` 缺省为 `root`。FE 与 BE 各使用
`http-server.http.port` 声明主监听，RPC 的 `novarocks.internal-communication.port` 独立配置。
BE 还须提供 `novarocks.internal-communication.control-port` 与
`novarocks.internal-communication.frontend-endpoint`。Data 和 Control 对外共用通告主机，
各有自己的端口。

两份角色目录均预检成功后才初始化共享日志、内存与执行服务。共享设置需要一致。
检查包括角色、RPC 互信、实际地址覆盖和端口冲突。控制器按相同配置目录规则检查
静态 catalog、本机凭据和 FE SQLite 路径。完整配置见[分布式部署](distributed.md)、
[角色本地 catalog 部署](catalogs.md)和 [RPC trust](internal-communication.md)。

## 启动

```bash
source docker/iceberg-rest/runtime/current/env.sh
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET="$(openssl rand -hex 32)"
NO_PROXY=127.0.0.1,localhost \
./target/debug/novarocks standalone --role all-in-one \
  --fe-etc-dir ./novarocks-fe.example \
  --be-etc-dir ./novarocks-be.example
```

任一 role runner 返回时，supervisor 会请求另一侧 shutdown、等待双方完成清理，并
保留 primary error。BE 两条 advertised endpoint 的启动就绪检查成功后会打印：

```text
NOVAROCKS_READY role=be grpc_port=9081 control_grpc_port=9082 advertise_host=127.0.0.1 pid=<pid> http_port=8082 node_id=example-be0 environment=local_example
```

FE 在 Trino 客户端监听绑定后另行打印就绪 marker；具体端口取自本次实际绑定：

```text
NOVAROCKS_READY role=fe trino_port=8080 pid=<pid> http_port=8081 node_id=example-fe environment=local_example
```

看到 marker 后再连接客户端。Trino CLI 使用当前 NovaRocks SQL 方言：

```bash
trino --server http://127.0.0.1:8080 --user root --execute 'SELECT 1'
```

Trino HTTP 只接受 Host 为 `localhost`、`127.0.0.1` 或 `[::1]` 的请求（可带数字端口），其他名称返回 403。
`X-Trino-User` 必须与配置 `user` 相同，不匹配返回 401。该入口提供本机单用户访问，没有客户端 TLS 或非空认证；
内部通信认证只作用于 FE/BE 的 RPC 通道。`--catalog` 与 `--schema` 由 CLI 放入每条语句的请求头，`USE` / `SET` 的会话变化随响应回写。

Trino 的 SQL 方言、时间语义、元数据查询、预编译语句和多语句事务没有因采用客户端协议而扩展。
结果中的宽整数、无符号整数、opaque 与精度大于 38 的 decimal 在 Trino 呈现规划期返回不支持的具名错误。
完成结果从准入后各页保留 `updateType`。空命令的 `columns` 为 `[]`；计数类命令提供 `rows bigint` 列，真实计数同时出现在数据行与 `updateCount`，没有真实计数时行值为 NULL 且不返回 `updateCount`。计数数据页仍带 `nextUri`，请求终页后才结算。

`query.max-length` 默认 `1000000`，接受 `0..=1000000000` UTF-16 code units；BMP 字符占一单位，补充平面字符占两单位。超过限制返回 `QUERY_TEXT_TOO_LARGE`，不启动语句工作。`novarocks.local-client.port=0` 由 OS 分配端口，以本次 ready marker 为准；旧 `mysql_port` 与 MySQL 载体配置在启动时明确拒绝。

## 本地 Iceberg

按 [Iceberg 快速上手](../iceberg-v3/quickstart.md) 启动本机 REST fixture，并使用同一份发布中的 FE、BE 角色目录。自行部署时在两份角色目录的 `catalog/` 中安装同名 Trino 定义，`iceberg.catalog.type` 显式选择 `rest` 或 `hive_metastore`。写入使用 REST。

## RPC 与主 HTTP 监听

| Role | RPC listener | 主 HTTP |
| --- | --- | --- |
| FE | `novarocks.internal-communication.port` 接收 report 与 announce | `http-server.http.port` 提供健康探针及管理读取 |
| BE | `novarocks.internal-communication.port` 为 Data，`novarocks.internal-communication.control-port` 为 Control | `http-server.http.port` 提供健康探针及管理读取 |

两个角色的主监听均开放匿名 `GET/HEAD /v1/info`。`nodeId` 取本角色的安装标识。
`starting` 在本次角色完成启动后保持 `false`，排空与最终清理阶段的 `state` 为
`SHUTTING_DOWN`。FE 用 `/readyz` 摘流，用 `/cluster-readyz` 检查是否有可放置的同版本 BE。
Trino 484 健康脚本从配置取主端口并访问 localhost，适用于固定非零端口且主监听可从 localhost 访问的部署。

`/metrics` 等管理读取需要 `X-Trino-User`。默认返回 OpenMetrics 1.0，旧抓取器可发送
`Accept: text/plain; version=0.0.4`，JSON 客户端继续使用 `/metrics?type=json`。OpenMetrics
为原名没有 `_total` 后缀的计数样本加上该后缀。本机 SQL、续页和取消使用 FE 本机端口，
开发诊断也使用本机端口并经过原测试会话授权。

BE Data 接受 task submission、status/result、普通 split/domain updates、catalog prune 和 peer
exchange/runtime-filter RPC；Control 接受 `ApplyTaskControlOperations` 与 `Heartbeat`。
错误域在认证后、读取 body 与调用 handler 前拒绝，不跨 listener 转发；BE→FE
`AnnounceBackend` 仍使用 FE 原有 RPC endpoint。

BE 两条 listener 各有自己的 Tokio runtime，Control 使用 `control_worker_threads`。
Data 32 与 Control 8 个 acquisition positions 不互借，2 秒握手期限覆盖 TLS/preface/
初始 SETTINGS；成功应用 peer SETTINGS 且完成实际 SETTINGS/ACK flush 才释放握手
位置，失败和取消等实际握手 owner 退出。Data 半开连接满位不会占用 Control 资格。
正常应用 stream 不受已完成握手的 2 秒期限约束。

两份 role 配置都在 bind 前检查文件描述符 soft limit：BE 至少 1024、FE 至少 2048，
所以这个组合启动方式也需要满足 FE 基线。检查只查询 `getrlimit(RLIMIT_NOFILE)`，不
修改或预留 FD。BE 的 RPC 描述符预算包括 518 Data + 20 Control + 2 listeners + 2 refusal
transients = 542，1024 基线余量为 482；它不证明其他文件或 Connector 已预留容量。
这些 listener 和资格也不宣称完整的进程资源归属图 或 bounded-root/V1 支持。

RPC listener 不安装 management HTTP route；management listener 不承载
gRPC service。metrics 也按 role-local registry 收集，因此同进程的 all-in-one 不会
把 FE 与 BE metrics 混在一个 endpoint。

Task 接收状态应从 BE management listener 的 `/metrics` 或
`/metrics?type=json` 读取。`novarocks_backend_rpc_ingress_slots` 按 ordinary/control
与 running/waiting 报当前占用和上限；`novarocks_backend_worker_context_reservations`
是独立的 Worker Context 门。`novarocks_backend_saturation_source_available` 中尚未
接入的 Exchange slot、内存账本读数表示 unavailable，不表示空闲。各读数及
async/blocking/registry 排队归因见 [分布式部署](distributed.md#内部通信入口容量与观测)。

## 本地 Iceberg REST 环境

```bash
docker/fixture-inputs/provision.sh
docker/iceberg-rest/up.sh
fixture_publication="$(python3 -c 'from pathlib import Path; print(Path("docker/iceberg-rest/runtime/current/published").resolve(strict=True))')"
source "$fixture_publication/env.sh"

NO_PROXY=127.0.0.1,localhost \
cargo run -p novarocks-server -- standalone --role all-in-one \
  --fe-etc-dir "$NOVAROCKS_FE_ETC_DIR" \
  --be-etc-dir "$NOVAROCKS_BE_ETC_DIR"
```

同一次 fixture 发布包含四份角色目录。all-in-one 使用其中的 FE 与 BE0。
连接时使用 READY 中的实际 FE 本机端口，生成的固定端口也由 `NOVA_ENV_TRINO_PORT` 导出。

当前 Server 的封闭 provider manifest 保留 Iceberg 与 Paimon。Paimon catalog 配置与
投影保留，目录和读取操作返回 `Unsupported`，不进入 pure catalogue。恢复须等待
paimon-rust 及其依赖支持 Arrow 60 与 zstd 0.14，并重新满足 ADR-0138 的授权读取边界；
见 [ADR-0204](../../adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md) 与
[Paimon Connector（读取暂停）](../connectors/paimon.md) 中保留的历史 fixture 和支持矩阵。旧
`[connector.starrocks]` 配置会在解析阶段明确失败。

## 停止与排障

前台运行时按 `Ctrl-C`。后台运行时记录 PID 并优先发送 `SIGTERM`。FE 收到信号后先
停止新 workload 准入，等待已准入工作最多 300 秒，再最多用 30 秒完成 teardown；all-in-one
会先完成 FE drain，之后才停止本地 BE。

| 现象 | 处理方式 |
| --- | --- |
| 启动前报 endpoint overlap | 为 FE Trino、FE 内部通信、BE Data、BE Control 与两侧 management HTTP 分配不同端口；也检查 wildcard bind。 |
| 启动前报 process configuration mismatch | 两份配置的 logging 与 data-runtime sizing 必须相同。 |
| FE 报旧 catalog 配置 | 将 v3 快照或 StateStore 目录声明转换成各角色的属性文件。 |
| 查询返回 NO_NODES_AVAILABLE | 检查所需 catalog 定义摘要及当前合格 BE 的清单。 |
| 内部通信配置校验失败 | 使 FE/BE 的 `deployment_id`、resolved shared secret 与 transport mode 完全相同；完整 secret rotation 只能 homogeneous restart。 |
| 缺少 BE Control 配置或 BE 不 Eligible | 显式填写 `novarocks.internal-communication.control-port`，核对两条 advertised endpoint 可达；FE Heartbeat 使用 Control，完整 descriptor 必须一致。 |
| 启动时内部通信文件描述符不足 | 在进程启动环境使 soft FD limit 至少 2048；Server 不会自动修改限制。 |
| RPC `Unauthenticated` 或 TLS handshake failure | 检查 secret/env、token clock 和双方 TLS profile；不要降级或删除 JWT 来绕过失败。 |
| 访问 `/metrics` 得到 gRPC 协议错误或 404 | 改访问对应 role 的 management HTTP port，而不是 gRPC port。 |
| 连接 Trino 失败或返回 403/401 | 等待 marker 中的实际 `trino_port`；使用本机名称，核对 CLI 的 `--user` 与 `novarocks.local-client.user`。 |
| Trino 查询返回 `ABANDONED_QUERY` | 客户端超过 `trino_client_timeout_ms` 没有请求该查询；检查分页消费或查询心跳，区别于原查询执行期限。 |
