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

# 在本机测试两个角色

`all-in-one` 用一个进程监督两个角色，分别读取普通 FE、BE 配置。首次试用请按[快速入门](README.md)先跑通无 Catalog 的查询。要在两个独立进程中复用配置，先停止本地测试进程，再按[部署教程](../deployment/README.md)启动。

## 编译

按[首次运行](README.md)编译并验证不带 Catalog 的本地配置。以下保留带数据湖的示例和诊断方法。

## 准备一对角色配置

使用仓库根目录的 [coordinator 示例](../../../../../novarocks-coordinator.example) 和
[worker 示例](../../../../../novarocks-worker.example)。`config.properties` 中的
`coordinator` 须与命令中的角色一致。两份 `node.properties` 共享一个
`node.environment`，各自声明 `node.id`、通告地址和数据目录。用
`internal-communication.shared-secret` 引用同一部署凭据。

coordinator 与 worker 各使用
`http-server.http.port` 声明各角色的主监听。worker 以 `discovery.uri` 指向 coordinator 主监听，Data 和 Control 分别缺省 9080 和 9081。它们共用公布主机并各自指定端口。

两份角色目录均预检成功后才初始化共享日志、内存与执行服务。共享设置需要一致。
检查包括角色、RPC 互信、实际地址覆盖和端口冲突。控制器按相同配置目录规则检查
静态 catalog 和本机凭据。完整配置见[分布式部署](../configuration/roles.md)、
[角色本地 catalog 部署](../configuration/catalogs.md)和 [RPC trust](../security/internal-communication.md)。

## 启动

下面的仓库示例包含 Catalog。先按[第一张 Iceberg 表](first-iceberg-table.md)准备 REST 服务和环境文件，再回到仓库根目录。

```bash
source docker/iceberg-rest/runtime/local/env.sh
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET="$(openssl rand -hex 32)"
NO_PROXY=127.0.0.1,localhost \
./target/debug/novarocks all-in-one \
  --coordinator-etc-dir ./novarocks-coordinator.example \
  --worker-etc-dir ./novarocks-worker.example
```

任一 role runner 返回时，supervisor 会请求另一侧 shutdown、等待双方完成清理，并
保留 primary error。worker 两条 advertised endpoint 的启动就绪检查成功后会打印：

```text
NOVAROCKS_READY role=worker grpc_port=9080 control_grpc_port=9081 advertise_host=127.0.0.1 pid=<pid> http_port=8082 node_id=example-be0 environment=local_example process_id=<uuidv7> control_endpoint=127.0.0.1:9081
```

coordinator 在 Trino 客户端监听绑定后另行打印就绪 marker；具体端口取自本次实际绑定：

```text
NOVAROCKS_READY role=coordinator pid=<pid> http_port=8081 node_id=example-fe environment=local_example process_id=<uuidv7>
```

看到 marker 后再连接客户端。在另一终端使用 Trino CLI。

```bash
trino --server http://127.0.0.1:8081 --user root --execute 'SELECT 1'
```

coordinator 在主监听提供 SQL，默认使用 HTTP 自报用户名。密码、HTTPS 和代理配置见[客户端身份](../security/README.md#客户端身份与主监听)。`--catalog` 与 `--schema` 由 CLI 放入每条语句的请求头，`USE` / `SET` 的会话变化随响应回写。

Trino 的 SQL 方言、时间语义、元数据查询、预编译语句和多语句事务没有因采用客户端协议而扩展。
结果中的宽整数、无符号整数、opaque 与精度大于 38 的 decimal 在 Trino 呈现规划期返回不支持的具名错误。
完成结果从准入后各页保留 `updateType`。空命令的 `columns` 为 `[]`；计数类命令提供 `rows bigint` 列，真实计数同时出现在数据行与 `updateCount`，没有真实计数时行值为 NULL 且不返回 `updateCount`。计数数据页仍带 `nextUri`，最后一行已发布且原业务完成后即可归还并发许可，客户端仍要领取终页。

`query.max-length` 默认 `1000000`，接受 `0..=1000000000` UTF-16 code units；BMP 字符占一单位，补充平面字符占两单位。超过限制返回 `QUERY_TEXT_TOO_LARGE`，不启动语句工作。`http-server.http.port=0` 由 OS 分配端口，以本次 ready marker 为准；旧 `mysql_port` 与 MySQL 载体配置在启动时明确拒绝。

## 本地 Iceberg

按 [Iceberg 快速上手](first-iceberg-table.md) 启动本机 REST fixture，并使用同一份发布中的 coordinator、worker 角色目录。自行部署时在两份角色目录的 `catalog/` 中安装同名 Trino 定义，`iceberg.catalog.type` 显式选择 `rest` 或 `hive_metastore`。写入使用 REST。

## RPC 与主 HTTP 监听

| Role | RPC listener | 主 HTTP |
| --- | --- | --- |
| coordinator | 只发起 RPC | `http-server.http.port` 接收 worker 公告，并提供健康探针及管理读取 |
| worker | `novarocks.internal-communication.port` 为 Data，`novarocks.internal-communication.control-port` 为 Control | `http-server.http.port` 提供健康探针及管理读取 |

两个角色的主监听均开放匿名 `GET/HEAD /v1/info`。`nodeId` 取本角色的安装标识。
`starting` 在本次角色完成启动后保持 `false`，排空与最终清理阶段的 `state` 为
`SHUTTING_DOWN`。coordinator 用 `/readyz` 摘流，用 `/cluster-readyz` 检查是否有可放置的同版本 worker。
Trino 484 健康脚本从配置取主端口并访问 localhost，适用于固定非零端口且主监听可从 localhost 访问的部署。

`/metrics` 等管理读取在默认 HTTP 上需要 `X-Trino-User`。默认返回 OpenMetrics 1.0，旧抓取器可发送
`Accept: text/plain; version=0.0.4`，JSON 客户端继续使用 `/metrics?type=json`。OpenMetrics
为原名没有 `_total` 后缀的计数样本加上该后缀。SQL 与续页共用主入口。开发诊断使用独立授权的私有 Unix socket。

worker Data 接受 task submission、status/result、普通 split/domain updates、catalog prune 和 peer
exchange/runtime-filter RPC；Control 接受 `ApplyTaskControlOperations` 与 `Heartbeat`。
RPC 错误域在认证后、读取正文与调用 handler 前拒绝。worker 公告使用 coordinator 主 HTTP。

worker 两条 listener 各有自己的 Tokio runtime，Control 使用 `control_worker_threads`。
两个角色共用进程的文件描述符限制，按实际连接和文件需要设置。
在 coordinator 的 `config.properties` 配置 `query.max-concurrent-queries` 和 `query.max-queued-queries`。
同样执行[语句排队和配置迁移规则](../administration/resources.md#默认资源组与语句排队)。
部署者按峰值并发、长期订阅、连接换代、目录和存储文件的实际使用设置进程 `RLIMIT_NOFILE`。
服务不提高或预留描述符，也不再按角色核对固定启动下限。监听遇到 `EMFILE` 或 `ENFILE` 后
等待 100 ms 再尝试接受连接，关闭可以打断等待。核对进程和系统的打开文件数以及各连接的
实际寿命，释放占用后用新连接验证恢复。已失败的发起请求仍按原期限和结果处理。

RPC listener 不安装 management HTTP route；management listener 不承载
gRPC service。metrics 也按 role-local registry 收集，因此同进程的 all-in-one 不会
把 coordinator 与 worker metrics 混在一个 endpoint。

Task 接收状态应从 worker management listener 的 `/metrics` 或
`/metrics?type=json` 读取。`novarocks_rpc_lane_streams` 反映真实入站流，
`novarocks_rpc_data_jobs` 反映阻塞作业，`novarocks_rpc_response_backings` 反映响应持有。
控制和 Root 的运行占用见 `novarocks_rpc_ingress_slots`。`novarocks_saturation_source_available` 中尚未
接入的 Exchange slot、内存账本读数表示 unavailable，不表示空闲。各读数及
async/blocking/registry 排队归因见 [分布式部署](../administration/resources.md#内部通信入口容量与观测)。

## 本地 Iceberg REST 环境

```bash
docker/fixture-inputs/provision.sh
# Prepare the shared project as described in docker/iceberg-rest/README.md.
source docker/iceberg-rest/runtime/local/env.sh

NO_PROXY=127.0.0.1,localhost \
cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir "$NOVAROCKS_COORDINATOR_ETC_DIR" \
  --worker-etc-dir "$NOVAROCKS_WORKER_ETC_DIR"
```

同一次 fixture 发布包含四份角色目录。all-in-one 使用其中的 coordinator 与 BE0。
连接时使用 READY 中的实际 coordinator 主端口，生成的固定端口也由 `NOVA_ENV_TRINO_PORT` 导出。

当前 Server 的封闭 connector manifest 保留 Iceberg 与 Paimon。Paimon catalog 配置与
投影保留，目录和读取操作返回 `Unsupported`，不进入 pure catalogue。恢复须等待
paimon-rust 及其依赖支持 Arrow 60 与 zstd 0.14，并重新满足 ADR-0138 的授权读取边界；
见 [ADR-0204](../../../../adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md) 与
[Paimon 当前限制](../connectors/paimon.md)。StarRocks 源码仅供参考，Server 未注册该连接器。

## 停止与排障

前台运行时按 `Ctrl-C`，后台运行时记录 PID 并优先发送 `SIGTERM`。正常停止先让 coordinator 排空和清理，再停止本地 worker。两个角色各用自己的[排空和最终清理窗口](../administration/lifecycle.md#启停顺序)。同一进程只退出一次，任一角色发生致命共享故障都会影响整个进程。关闭前分别从两个角色的管理端口保存[分离工作指标](../administration/metrics-migration.md#查询停止后仍在运行的工作)。

| 现象 | 处理方式 |
| --- | --- |
| 启动前报 endpoint overlap | 为 worker Data、worker Control 与两侧主 HTTP 分配不同端口；也检查 wildcard bind。 |
| 启动前报 process configuration mismatch | 两份配置的 logging 与 data-runtime sizing 必须相同。 |
| coordinator 报旧 catalog 配置 | 将 v3 快照或 StateStore 目录声明转换成各角色的属性文件。 |
| 查询长时间没有开始，或报 worker 台数不足 | 没有合格的 worker，查询正在[等待上线](../administration/resources.md#等待-worker-上线)。检查 worker 是否启动并登记。 |
| 查询返回 NO_NODES_AVAILABLE | 检查所需 catalog 定义摘要及当前合格 worker 的清单。 |
| 内部通信配置校验失败 | 使 coordinator/worker 的 `deployment_id`、resolved shared secret 与 transport mode 完全相同；完整 secret rotation 只能 homogeneous restart。 |
| 缺少 worker Control 配置或 worker 不 Eligible | 核对公布的 Data 和 Control 可达。同机默认端口冲突时覆盖 `novarocks.internal-communication.control-port`；coordinator Heartbeat 使用 Control，完整 descriptor 必须一致。 |
| 接受连接时出现 `EMFILE` 或 `ENFILE` | 分别检查进程和系统的打开文件数，区分长流、换代重叠和泄漏。释放描述符后验证新连接。 |
| RPC `Unauthenticated` 或 TLS handshake failure | 检查 secret/env、token clock 和双方 TLS profile；不要降级或删除 JWT 来绕过失败。 |
| 访问 `/metrics` 得到 gRPC 协议错误或 404 | 改访问对应 role 的 management HTTP port，而不是 gRPC port。 |
| 连接 Trino 失败或返回 403/401 | 核对 READY 主端口、CLI 用户名与认证方式。 |
| Trino 查询返回 `ABANDONED_QUERY` | 客户端超过 `query.client.timeout` 没有请求该查询；检查分页消费或查询心跳，区别于原查询执行期限。 |
