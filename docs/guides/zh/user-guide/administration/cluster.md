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

# 集群检查和节点发现

[集群运维](README.md) · [安全配置](../security/README.md)

## 验证集群

以下在 FE 主机使用 Trino CLI 和 HTTP 自报身份。将端口换成实际主监听端口。示例对应[本机独立部署](../deployment/README.md)。

```bash
trino --server http://127.0.0.1:18040 --user root --execute 'SELECT 1'
```

`--catalog lake --schema sales` 可把 catalog/schema 名称带入每条语句；服务端只在实际使用名称时解析存在性。
CLI 按响应头应用 `USE` / `SET` 产生的会话变化。客户端必须沿 `nextUri` 消费至结束页：最后一个数据页仍带 `nextUri`，
下一次请求才确认它；重试同一 token 得到相同响应，`DELETE nextUri` 请求取消查询。

HTTP 入口观察可使用以下两项；它们不证明 worker 已经获得调度资格：

```bash
curl --noproxy '*' -fsS http://127.0.0.1:18040/v1/info
curl --noproxy '*' -fsSI -H 'X-Trino-User: root' http://127.0.0.1:18040/v1/statement
```

采用 Trino 客户端协议不扩展 SQL 方言、时间语义、元数据查询、预编译语句或多语句事务。
Trino 呈现对宽整数、无符号整数、opaque 与精度大于 38 的 decimal 在规划期具名拒绝；DDL 与会话语句提供 `updateType`，
没有真实逻辑写计数时不填 `updateCount`。

检查集群就绪与 worker 成员。版本不符时，查看管理行中的 `version_status`、`node_version` 和 coordinator 告警。

```bash
curl --noproxy '*' -fsS "http://127.0.0.1:18040/cluster-readyz"
curl --noproxy '*' -fsS -H 'X-Trino-User: operator' "http://127.0.0.1:18040/novarocks/v1/workers"
```

管理请求访问 coordinator 的主 HTTP 监听。排查某台 worker 时按以下顺序核对。

1. 用相同实例路径执行 `bin/launcher status --etc-dir DIR`，记录活动 PID。
2. 找到该 PID 对应的 `NOVAROCKS_READY`，取安装 `node_id`、本次 `process_id`、本机监听端口及公布的 `control_endpoint`。NAT 场景下公布的 Control 端口可以与本机端口不同。
3. 用 `control_endpoint` 在 `GET /novarocks/v1/workers` 的 schema 5 `workers[]` 中定位行，查看 `last_announce_age_ms`。登记后尚未取得描述符时，`node_id`、`process_id` 及 Data `endpoint` 均为空。
4. 核对该行的 `node_id`、`process_id` 与 READY 一致，且 `identity_verified=true`。按安装名查询 `system.runtime.nodes`，它展示已观察到且版本匹配的 worker，`state` 为 `active`、`shutting_down` 或 `inactive`，含义见[系统表](../sql-statements/system-tables.md#systemruntimenodes)。同名安装分别产行；管理响应的 `conflicts` 列出当前进程及已知的 HTTP、Control RPC 和 Data RPC 地址。
5. 核对 `eligible=true` 表示可参与新查询的放置。通过 `GET /novarocks/v1/cluster` 的 schema 8 `cluster.eligible_worker_count` 查看汇总。同一资源的顶层 `coordinator` 对象提供该 coordinator 的安装名和本次进程 UUID，零个合格 worker 时也可读取。

无登记行时，先查看 worker 日志里的公告入口和失败原因。coordinator 的 `novarocks_worker_announce_total{outcome}` 只统计进入登记处理的公告，网络发送失败与登记前的认证拒绝均未进入该计数。

```sql
SELECT node_id, http_uri, node_version, coordinator, state
FROM system.runtime.nodes
WHERE node_id = 'demo-be1';
```

执行最小查询：

```sql
SELECT 1;
```

已有 lake.sales 时，使用 `USE lake.sales` 选择有效的 catalog 和 schema。如果后续 `USE lake.missing` 返回 `NOT_FOUND`，会话仍可沿用原选择。执行 `SELECT current_catalog, current_schema` 可核对当前会话。普通表查询按对象层级返回 `CATALOG_NOT_FOUND`、`SCHEMA_NOT_FOUND` 或 `TABLE_NOT_FOUND`。

如果集群连接了 external Iceberg catalog，再执行一条真实表查询，确认 coordinator 调度、worker 执行和外部存储访问均可用。配置了 Paimon catalog 时，确认 catalog 投影保留、目录及读取操作返回 `Unsupported`。Paimon 的恢复条件与恢复后的外部 GC/expiration 保留前提见 [Paimon Connector（读取暂停）](../connectors/paimon.md)。

## 发现与管理 worker

worker 以 `config.properties` 的 `discovery.uri` 指定一个或多个逗号分隔的 HTTP(S) 入口。每次启动生成新的 UUIDv7，向每个入口公告 Control 地址。coordinator 每次拉取核对地址、部署、完整发布版本、状态及能力，并按准确进程和清单承诺核实 catalog。

使用反向代理时，将 worker 的 `discovery.uri` 指向含前缀的公开入口。

```properties
discovery.uri=https://coordinator-gateway.example/analytics
```

代理将 `/analytics/novarocks/v1/announce` 转发到 coordinator 主 HTTP 的 `/novarocks/v1/announce`，保留请求方法、`text/plain` 正文和 `X-NovaRocks-Internal-Bearer`。代理附加 `X-Forwarded-*` 时，在 coordinator 的 `config.properties` 根据部署选择 `http-server.process-forwarded=IGNORE` 或上述受信的 ACCEPT。私有代理 CA 可通过 worker 进程的 `SSL_CERT_FILE` 或 `SSL_CERT_DIR` 配置，具体校验规则见 [内部通信](../security/internal-communication.md#worker-公告入口和-https-信任)。

中断公告满 30 秒后，既有 worker RPC 即使仍健康也会失去新放置资格。确保代理随 coordinator 同步启动和恢复。多入口均可登记，部署者负责将 SQL 调度流量交给唯一的 active coordinator。

用目标版本的 `--print-config` 检查每份目录，核对 worker 的 `discovery.uri` 和实际公告地址。成组部署所有角色二进制、目录、fixture 与管理读取器。

## 常见问题

| 现象 | 处理方式 |
| --- | --- |
| 管理 API 的 `workers[]`为空 | 确认 worker 已启动、`discovery.uri` 可达 coordinator 主 HTTP 公告路由，且所有角色的内部通信配置一致。 |
| worker 一直不 Eligible | 确认 coordinator 能访问 worker 的两个 advertised endpoint，特别是 Heartbeat 的 Control 端口；核对登记控制地址、最近心跳及 catalog、进程与发布版本诊断。 |
| `Unauthenticated` 或内部通信配置导致启动失败 | 核对每个 coordinator/worker 的 `node.environment`、解析后的共享秘密与传输模式。 |
| TLS handshake / certificate failure | 所有 role 必须使用同一 TLS mode；检查 advertised IP/DNS reference 与 certificate SAN，PEM mode 还要检查显式 trust roots。 |
| Trino 返回 HTTP 403/401 | 核对有效协议、自报开关、CLI 用户名与选定的认证方式。 |
| Trino 返回 `ABANDONED_QUERY` | 客户端超过 `query.client.timeout` 没有拉取或心跳；这与查询执行超时不同。 |
| 查询报 `GENERIC_INSUFFICIENT_RESOURCES`，说明 worker 台数不足 | 等到时限仍不够[要求的台数](resources.md#等待-worker-上线)。报错写明要求台数和当时台数，先恢复或注册 worker。 |
| 查询报 `NO_NODES_AVAILABLE` | 安排计算时没有可用的 worker，或没有 worker 安装了所需的 catalog。核对存活的 worker 及其 catalog 清单，再重新提交。 |
| coordinator 启动时拒绝 catalog | 运行 `bin/launcher run --etc-dir DIR --print-config --format json` 核对角色中的 catalog 文件和引用。动态模式需要开发构建和 coordinator 的 `catalog.store=memory`。 |
| worker 启动时配置校验失败 | 核对 `discovery.uri`、角色专用键及两条 RPC 监听的非零独立端口。 |
| RPC 或 management endpoint 冲突 | 让 coordinator 主监听、worker Data gRPC、worker Control gRPC、worker management HTTP 使用不重叠的 bind endpoint；同时检查 wildcard bind。 |
| 接受连接时出现 `EMFILE` 或 `ENFILE` | 分别检查进程和系统的打开文件数，区分长流、换代重叠和泄漏。释放描述符后验证新连接。 |
| `/metrics` 在 gRPC port 不可用 | 改访问对应 role 的 `http-server.http.port`；metrics 使用 role-local registry，不会跨 coordinator/worker 混合。 |
