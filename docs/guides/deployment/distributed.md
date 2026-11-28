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

# 分布式部署

分布式部署使用 NovaRocks native 角色能力，将协调节点和计算节点拆分为不同进程。FE 角色提供 Trino HTTP 客户端入口、SQL 解析、优化和 fragment 调度；BE 角色通过独立的 Native Data 与 Control gRPC listener 执行 fragment 和处理控制请求。

该模式不依赖 StarRocks FE。当前 Server 的封闭 provider manifest 保留 Iceberg 与 Paimon；Iceberg 保留现有读写能力。Paimon 保留注册、catalog 配置与投影，目录和读取操作返回 `Unsupported`，不进入 pure catalogue。恢复须等待 paimon-rust 及其依赖支持 Arrow 60 与 zstd 0.14，并重新满足 ADR-0138 的授权读取边界，见 [ADR-0204](../../adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md)。StarRocks 已废弃，没有 active read capability，旧 `[connector.starrocks]` 配置会在启动解析阶段明确失败。

## 部署拓扑

典型拓扑如下：

```text
Trino client
  |
  v
NovaRocks role=fe
  |  Native self-registration + FE-pull exact heartbeat verification
  v
NovaRocks role=be  +  NovaRocks role=be  +  ...
```

角色说明：

| 角色 | 作用 | 对外端口 |
| --- | --- | --- |
| `fe` | 接收客户端语句，解析 SQL，优化计划，调度 fragment 到后端 | Trino HTTP：`[standalone_server].trino_port`；Native coordinator-report gRPC：`[server].grpc_port`；FE management HTTP：`[server].http_port` |
| `be` | 执行 FE 下发的 fragment，处理 exchange、结果回传和 lifecycle control | Native Data gRPC：`[server].grpc_port`；Native Control gRPC：`[server].control_grpc_port`；BE management HTTP：`[server].http_port` |

## 前提条件

- FE 节点和所有 BE 节点使用同一版本的 NovaRocks。
- FE 节点可以访问每个 BE 的 advertised Data 与 Control endpoint；BE 之间可以访问对方的 advertised Data endpoint。
- BE 节点可以访问 FE 原有的 `grpc_port`，用于 announce 与 coordinator report；FE 不为这些请求新增 BE Control listener。
- 所有 FE/BE 配置必须有完全相同的 `[native_trust].deployment_id`、shared
  secret 与 transport mode；Native JWT 是 mandatory，TLS 只是在其上增加的可选层。
- 所有 BE 节点都能访问相同的数据源、对象存储和 catalog。
- 如果使用静态对象存储绑定，相关 FE/BE 节点须配置覆盖各自用途的访问域、endpoint 和 path-style；REST Catalog 的 vended 执行材料由实际签请求的 BE 按需取得：
  BE 用 catalog 定义中 `DataCredentialVending` 绑定所指的本地身份认证，按 FE 冻结的公开路由上下文（完整请求地址与公开路由请求头）发出请求，因此每个 BE 都须能访问 FE 会话实际使用的 REST 地址（含 `/v1/config` 的 `overrides.uri`）与服务端给出的凭证端点，且不经重定向。
- `role=fe` 必须显式选择 `[catalog_source]`。StaticFile 从一份挂载的完整 snapshot 启动；
  DynamicStateStore 才要求可用的 SQLite `[state_store]` 并允许 SQL catalog mutation。StateStore
  不是 backend membership source。backend desired lifecycle 属于外部 orchestrator，FE 的 observed
  registry 会由 BE announce 和 FE-pull heartbeat 在重启后重建。SQLite 只适用于恰好一个 active FE；多 FE
  fencing/takeover 尚未实现，不能由 StateStore SPI 或 SQLite 配置字段推断。

## 编译 NovaRocks

分布式部署使用 NovaRocks native runtime。FE 角色和 BE 角色使用同一个 NovaRocks 二进制文件，且必须包含一致的 Iceberg/Paimon 私有 descriptor 与 revision；建议构建同一 release 二进制后分发到所有节点。

推荐构建命令：

```bash
cargo build --release -p novarocks-server
```

本地伪分布式验证时，也可以使用 debug 构建加快迭代：

```bash
cargo build
```

后续启动命令中的 `./target/release/novarocks` 可相应替换为 `./target/debug/novarocks`。

## 配置 BE 节点

BE 必须显式配置非零的 `[server].control_grpc_port`，并使它与 Data 的
`[server].grpc_port`、management 的 `[server].http_port` 不同。Control 端口不会由
Data 端口加一或缺省值推导。两条 Native listener 不提供 management route，management
listener 也不提供 Native gRPC service。同一 address family 内不能让任意 listener
复用相同 bind endpoint，wildcard bind 也会与同端口具体地址冲突。

Data 与 Control 共用准确的 advertised reference host，并使用独立端口。
`[cluster].advertise_port` 指定 Data 的外部端口；可选的
`[cluster].advertise_control_port` 指定 Control 的外部端口，未配置时使用显式的
`[server].control_grpc_port`。若部署使用 NAT 或端口映射，两个外部端口都必须映射到
各自 listener，且 advertised Data 与 Control endpoint 必须不同。TLS 身份及防火墙规则
必须同时覆盖这两条连接路径。

示例 `be-1.toml`：

```toml
log_level = "info"

[server]
host = "0.0.0.0"
grpc_port = 9080
control_grpc_port = 9081
http_port = 8040
# Keep this aligned with terminationGracePeriodSeconds: 360 below.
frontend_drain_timeout_ms = 300000
frontend_cleanup_timeout_ms = 30000

[native_trust]
deployment_id = "analytics-prod"
shared_secret = "${ENV:NOVAROCKS_NATIVE_SHARED_SECRET}"

[cluster]
role = "be"
frontend_endpoint = "fe.native.example:9080"
advertise_host = "10.0.0.11"
# For NAT, set the exact externally reachable ports separately.
# advertise_port = 29080
# advertise_control_port = 29081

[runtime.native_ingress]
worker_threads = 8
max_blocking_threads = 64
ordinary_running = 8
ordinary_waiting = 8
control_worker_threads = 4
control_running = 4
control_waiting = 4
ordinary_request_max_bytes = 67108864
ordinary_response_max_bytes = 67108864
control_request_max_bytes = 1048576
control_response_max_bytes = 67108864

[connector.object_store]
endpoint = "http://10.0.0.20:9000"
access_key_id = "${ENV:AWS_S3_ACCESS_KEY_ID}"
access_key_secret = "${ENV:AWS_S3_SECRET_ACCESS_KEY}"
enable_path_style_access = true
```

`[runtime.native_ingress]` 的 BE 容量按 listener 生效，不是 FE 整集群查询配额。
调大 `ordinary_request_max_bytes` 以传输宽行时，应同时让 `exchange_io_max_inflight_bytes`
不小于由此推导出的 exchange 单元载荷边界（请求上限减去 `DeliverExchangeUnit` 的非载荷上界）。
否则一个超过在途字节预算的单元会独占该 BE 的 exchange 发送，直到它完成。这只影响效率，
配置加载不因此拒绝。
Data listener 使用 `worker_threads` 与 ordinary 运行/等待资格；Control listener 有自己的
线程、Tokio runtime、`control_worker_threads` 与 control 运行/等待资格。后者的小请求界
和控制执行器不会排进 Data listener 的运行队列。

RPC endpoint 由唯一的 Native method manifest 决定，认证后在读取 request body 和调用
handler 前拒绝错误域，不转发到另一条 listener：

| BE endpoint | 接受的方法 |
| --- | --- |
| Data | `ApplyTaskOperations`、`SubscribeTaskStatus`、`FetchRootResult`、`FetchTaskDynamicFilters`、`GetFinalTaskInfo`、`PruneCatalogs`、`ExchangeUnary`、`TransmitRuntimeFilterEnvelope` |
| Control | `ApplyTaskControlOperations`、`Heartbeat` |

`AnnounceBackend` 发到 FE 原有 Native endpoint；已退役的 `FetchResult`、`FetchTaskResult` 和 `Exchange`
不因换一个端口而恢复。FE 每个已准入 attempt 冻结完整 BE descriptor，再按具体 RPC method
选择其中的 Data 或 Control endpoint，不重新查询 membership，也不在 Control 缺失时拨 Data。
消息尺寸门位于 protobuf 对象构造之前，Worker 的 Context reservation 仍是另一道
独立门。等待资格可以设为零；`ordinary_running` 不得超过
`max_blocking_threads`，`control_running` 不得超过 `control_worker_threads`，
control 请求/响应上限也不得超过各自 ordinary 上限。Server 在启动前验证这些关系。
四个 `*_request_max_bytes` / `*_response_max_bytes` 按具体 Native 方法生效；示例中的 64 MiB 是默认值，
不是配置天花板。FE 客户端与 BE 入口应部署相同的消息上限；提高上限时同步调整两侧，并核对原请求
排队窗口能容纳最大请求与必要控制载体。旧的 Task 描述符额度配置不再使用，48 MiB 只作组批目标，
不能替代具体方法的有效线长限制。gRPC 的 32 位长度表示范围与 checked arithmetic 仍保留。

上述默认组合的帧尺寸乘积估算是普通类 2048 MiB、控制类 520 MiB；它用于审查配置，
不是进程 RSS 或累计保留回复的内存上界。Joint 只登记回复布局责任，不提供回复总字节配额或物理内存
授予；请求窗口与结果窗口也不替代该容量。实际资源与退出边界见
[ADR-0227](../../adr/ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md)。

启动 BE：

```bash
NO_PROXY=127.0.0.1,localhost \
./target/release/novarocks standalone --role be --config ./be-1.toml
```

启动成功后会输出：

```text
NOVAROCKS_READY role=be grpc_port=9080 control_grpc_port=9081 advertise_host=10.0.0.11 pid=<pid>
```

BE readiness marker 在两条 advertised endpoint 的启动就绪检查成功后发布；其中两个
`*_grpc_port` 是本地 bind 端口，不能替代 NAT 后的 advertised port。`role=be` 不提供
客户端 SQL 端口。所有角色均拒绝 `--port`；端口由对应角色 TOML 配置。

`[connector.object_store]` 是 native connector 当前读取 Iceberg/S3 数据时使用的
role-local 静态启动配置。静态绑定须使 FE metadata 用途和 BE execution 用途分别获得
覆盖所需资源的访问权；这不要求两种用途共享 secret。REST Catalog 的 vended 材料
由签请求的 BE 本地 `StorageAuthority` 按需取得和续期。FE 随凭证租约公告取得路径：
两条路径（凭证端点、load-table）都携带 FE 从自己唯一的 catalog 会话冻结的公开路由上下文，
即完整请求地址与公开路由请求头（catalog 定义的 `header.*`，以及
`iceberg.rest.server-routing-headers` 声明过的服务端下发请求头），load-table 路径另带表身份与
期望的表 UUID；其中从不包含令牌、client secret 或任何其他认证材料。BE 用自己的
`DataCredentialVending` 身份认证，不建立自己的 catalog 会话，也不请求 `/v1/config`。
FE 无法形成路由上下文时（缺少 `DataCredentialVending` 绑定、服务端下发了未声明的请求头、
超出数量或字节上限）在派发之前拒绝查询。native fragment 只携带文件、
split 和 catalog 标识，不携带凭据；不能把只存在于 FE 内存中的
catalog 配置或 FE metadata secret 当作 BE 的执行材料。见
[ADR-0151](../../adr/ADR-0151-credential-renewal-is-driven-by-the-consumer.md) 与
[ADR-0175](../../adr/ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md)。

Secret-bearing startup scalars accept literals or only exact `${ENV:VAR}` references. Every
FE and BE resolves its own startup snapshot once; changing a secret requires restarting the
affected process. Credentials never enter native fragments or FE-to-BE transport.

## 配置 FE 节点

FE 节点启动 `server.grpc_port` 接收 BE coordinator report 和 authenticated backend
announce，并启动独立 `server.http_port` 暴露 FE-scoped metrics 和 lifecycle observation。
Native listener 不承载 management HTTP。FE 的 catalog source 必须显式选择；StaticFile 可配合
可丢弃的本地 SQLite Accelerator carrier，DynamicStateStore 则使用 StateStore 作为 catalog
authority。无论哪种 mode，StateStore 都不持久化 backend membership：BE 由外部 orchestrator
创建，并向 FE self-register。

示例 `fe.toml`：

```toml
log_level = "info"

[state_store]
provider = "sqlite"
cluster_id = "production-cluster"
path = "meta/fe-state-store.sqlite"

[catalog_source]
# This distributed example creates catalogs through SQL.
mode = "dynamic-state-store"

[server]
host = "0.0.0.0"
grpc_port = 9080
http_port = 8040

[native_trust]
deployment_id = "analytics-prod"
shared_secret = "${ENV:NOVAROCKS_NATIVE_SHARED_SECRET}"


[runtime.native_ingress]
worker_threads = 8
max_blocking_threads = 64
# Match the effective Native message limits on the BE nodes.
ordinary_request_max_bytes = 67108864
ordinary_response_max_bytes = 67108864
control_request_max_bytes = 1048576
control_response_max_bytes = 67108864

[standalone_server]
trino_port = 8080
trino_client_timeout_ms = 300000
trino_query_max_length = 1000000
user = "root"

[connector.object_store]
endpoint = "http://10.0.0.20:9000"
access_key_id = "${ENV:AWS_S3_ACCESS_KEY_ID}"
access_key_secret = "${ENV:AWS_S3_SECRET_ACCESS_KEY}"
enable_path_style_access = true

[cluster]
role = "fe"
heartbeat_interval_ms = 1000
heartbeat_timeout_retries = 3
backend_announce_lease_ttl_ms = 5000
```

升级时从现有 FE 配置移除 `[runtime.frontend_constant_policy]`。配置解析会将旧表报告为未知字段。

FE 的 `[runtime.native_ingress]` 设置本角色 Native report listener 的 async worker 与 blocking pool，
同时给 FE Native 客户端提供各方法的有效请求/回复长度配置；上例显式与 BE 消息上限保持一致。
Task ordinary/control 的运行与等待资格仍属于 BE listener，不是 FE 的整集群查询配额。
提高消息上限不会自动增加原 transport 队列、BE Task 准备或结果窗口的实际资源容量。

`[catalog_source]` 是 catalog desired-state 的唯一 authority。上例的 `dynamic-state-store`
使 `[state_store]` 成为该 authority 的 durable carrier；StaticFile deployment 仍可配置 SQLite
作为可重建 Accelerator carrier，但必须只从 static snapshot 读取 catalog truth。membership 只是
可重建的内存投影：FE 重启后由仍在运行的 BE renew announce 重建。不得添加第二套 metadata store、seed
或内存 fallback。持久用户表属于 external Iceberg 或 Paimon catalog；Iceberg 当前支持
native 读写，Paimon 保留 catalog 配置与投影，目录和读取操作已暂停。`[connector.object_store]` 只提供 connector execution 的进程本地凭据。

启动 FE：

```bash
NO_PROXY=127.0.0.1,localhost \
./target/release/novarocks standalone --role fe --config ./fe.toml
```

启动成功后会输出：

```text
NOVAROCKS_READY role=fe trino_port=8080 pid=<pid>
```

FE 的 Trino 客户端入口固定绑定 `127.0.0.1`，不读取 `[server].host` 扩展监听地址。
Trino 的 `trino_port` 默认 `8080`，使用 `[standalone_server].user`（默认 `root`）；`trino_client_timeout_ms` 默认 `300000`，
约束两次针对同一查询的客户端请求间隔，`HEAD nextUri` 也刷新它。单个 HTTP 响应另有 30 秒写出期限；期限到达只中止本次响应，原页可按同 token 重试。
查询执行继续使用原查询期限与取消。Trino 端口应与 FE 的 Native gRPC 和 management HTTP 端口分别配置。
`trino_query_max_length` 默认 `1000000`，接受 `0..=1000000000` UTF-16 code units；超限返回 `QUERY_TEXT_TOO_LARGE`。`trino_port = 0` 使用本次 ready marker 中 OS 分配的端口；旧 MySQL listener 配置明确拒绝。

Trino 请求的 Host 必须是 `localhost`、`127.0.0.1` 或 `[::1]`（可带数字端口），否则返回 403；语句请求的 `X-Trino-User`
必须等于配置用户，否则返回 401。生成 `nextUri` 时保留本机名称及显式端口，并将数字端口规范化。
该入口没有客户端 TLS 或非空认证；Native trust 不保护客户端 HTTP。如果从其他主机使用客户端，可通过 SSH tunnel 连接 FE 本机入口：

```bash
ssh -L 18080:127.0.0.1:8080 user@fe-host
```

随后客户端连接 `http://127.0.0.1:18080`，请求 Host 仍为允许的本机名称；远端身份与通道保护由 SSH 提供。

## Native 握手资格与文件描述符基线

BE 进程的 Native acquisition 资格按 Data 32、Control 8 独立计数，同类的实际
accepted/dial 路径使用同一资格来源，两个类别不互借。listener 在应用 clone、connection
任务和 TLS/H2 I/O 前取得资格；不足时关闭刚 accepted 的连接，不排一个无界握手队列。
从 accept 开始的 2 秒绝对期限覆盖 TLS、preface 和初始 SETTINGS。只有 peer SETTINGS
已成功校验并应用、初始本地 SETTINGS 与 ACK 已实际 flush 后才归还握手资格；失败或取消
等待实际握手 owner 退出。成功后正常应用 stream 不再受这条握手期限约束。

独立 listener/runtime 与 Control 8 个位置，使 Data 半开连接耗尽其 32 个握手位置时不会
占用 Control 握手资格。这不是所有 CPU、socket、TLS、stream、缓存及外部 Connector
owner 的完整资源隔离证明，也不代表已经发布 bounded-root/V1 支持。

启动在 bind 前只通过 `getrlimit(RLIMIT_NOFILE)` 查询 soft/hard limit：BE 的 soft limit
至少 1024，FE 至少 2048。不满足时启动失败；NovaRocks 不调用 `setrlimit` 自动提高限制。
部署者应在进程启动环境或服务管理器中设置符合基线的限制。

当前 BE Native 物理 stock 算术是 Data 518 + Control 20 + 2 listener + 2 accepted refusal
transient，共 542 个 socket positions；1024 基线留下 482 的算术余量。查询和比较本身不
预留这些 FD，也不证明 Connector、普通文件、OS scheduler 或其他进程内使用者已取得
独立 FD headroom。FE 的 2048 是本角色 operational baseline，不由 BE 的 542 推导。

## Native 入口容量与观测

BE management HTTP 的 `/metrics` 或 `/metrics?type=json` 提供当前 Native 门的具名读数。
`novarocks_backend_native_ingress_slots{class,phase,dimension}` 可比较 ordinary/control
的 running/waiting `used` 与 `limit`；`novarocks_backend_native_response_backings`
显示仍持有资格的 body/DATA backing，
`novarocks_backend_worker_node_resources{resource}` 显示原 Worker 账本仍持有的
任务、准备与请求额度，以及 Context 元数据数量；Context 数量不是准入上限。
`novarocks_backend_native_ingress_oldest_wait_since_unixtime_seconds`、
`novarocks_backend_native_ingress_last_progress_unixtime_seconds` 与拒绝/等待累计计数辅助
判断门是否在推进。`novarocks_backend_native_async_first_poll_lag_seconds` 与
`novarocks_backend_native_blocking_queue_wait_seconds` 分别观察 async 首次调度与仍由
exchange、RF、catalog、heartbeat 使用的 blocking 排队。Task 协议控制由共用控制面推进；
旧独立控制线程及其 `novarocks_backend_native_control_queue_wait_seconds` 指标已退役。
Worker 不再有全局任务注册表锁观察指标。
`novarocks_backend_control_plane_pollers{worker,resource}` 从原 poller 读取阶段、
单调时间、Core/host 推进和 timer 观察；阶段 5 只表示循环退出，不证明已 join。
`novarocks_backend_control_runtime_inputs{class,resource}` 观察各输入类别的实际步数、
工作量、panic 与时间采样；`handoff_to_step` 包含入锁前交接等待，`step_elapsed`
使用原单调时钟，不是 CPU 时间。没有时间来源时不输出时长。
`novarocks_backend_control_runtime_ledger{resource}` 与
`novarocks_backend_control_runtime_capacity_refusals{reason}` 分别保留账本锁竞争、
Scope 失效和按类型分类的容量事务结果；`exhausted` 仍是普通背压，不产生新的失败政策。
`novarocks_backend_control_runtime_inventory{resource}` 直接遍历原账本，每次 scrape 最多
访问 256 条记录，只有本轮完整遍历才输出新观测区间；其起止时间、访问数与
`novarocks_backend_control_runtime_observation_available{source}` 一起判断。
跨页结果不是同一瞬间的库存，未完成或 busy 不使用旧缓存或默认零。
库存诊断失败由 `novarocks_backend_control_runtime_observation_errors{source,reason}`
保留准确类别，该区间不输出，其它原指标仍可采集。
Work 的 queued/started/body-exited 阶段与原 Report/owned-position 库存分别列出；
queued 不等于实际执行器排队，body 退出也不等于报告已消费或额度已归还。
`novarocks_backend_worker_admission{resource}` 的逻辑票据数是元数据观察，
不授予容量，也不证明真实退出。
`novarocks_backend_protocol_retention{owner,resource}` 分别观察 `context`、`ticket`、
`control` 与 `inbound` 原保管者的记录库存。`ticket_records`、`acquisition_decisions`、
`replay_decisions` 不等同于 `logical_live_grants`；拒绝重放可有 decision 而无 ticket。
`compact_participations` 来自同原 Core 已提交的压缩事实；`failed_custodians` 来自实际失败
保管者，冷 Core 后失败时二者可以重叠。失败 Core 未提供的 `decided_task_records`
明确不可用，不从目录数或 Task 地址反推。`control{directory_records}` 仅是 Root 原目录行数，
不等同于保留 Context 数。
`metadata_bytes_estimate` 仅为定义范围内的结构估计：Core 的 inline header/key/value、
冷 Core 已决定 Task 的 inline 记录，以及 inbound 原 Vec capacity / sources slice / closes
slice 结构尺寸；不计 Arc 共享 backing、BTree/HashMap 节点、allocator overhead 或 RSS。
`indirect_backing_bytes_available=0` 明确表示这些额外字节未知，不是零字节。
估计溢出时 `metadata_bytes_estimate_available=0` 并省略值。失败 custodian 只估计同原
retirement identity/origin；未检查的 Core 内容仍未知，不能据此声称完整内存归属。
`novarocks_backend_protocol_retention_snapshot_available{owner}` 区分缺失、busy 或 poisoned
owner；不可用时省略该 owner 数值，不能用上次读数或零替代。跨 owner 采样不是原子快照，
记录与估计均不授准入容量、不触发提前淘汰，也不能作为物理退出证明。
`novarocks_backend_task_preparation_snapshot_available` 为 1 时，本次 scrape 含有
原 preparation ledger 和物理公平队列的分别采样。队列出队、Installed 或 terminal
都不替代完整准备工作实际退出；只有实际退出后才归还准备额度。
缺失采样 owner 或独立采样锁忙时，该指标为 0 并省略该族数值；不能解释成零占用
或沿用旧读数，也不能推断整个控制面被锁住。Root ownership、execution quiescence、
control plane 与 admission 各有自己的 availability 指标和采样边界。
`novarocks_backend_execution_quiescence{resource}` 区分原执行责任与冷 Context/Root
元数据，`novarocks_backend_root_ownership{resource}` 观察实际通道与 holder。
跨 owner 采样不构成原子快照，任何 gauge 也不签发业务收敛或退款证明。
`novarocks_backend_saturation_source_available` 对尚未接入此读数面的 Exchange slot
与内存账本报告 unavailable（值为零），不能把它解释成这些资源空闲。

## 内存分配归属与残留诊断

每个 BE 的 management 端口导出本进程的内存读数。Server 全局 allocator 记录不同尺寸的请求。Work 裁决使用原资金和实际交付的承诺，query 和 residual 读数是独立的物理字节采样。普通小对象可能进入进程盲区。

| 指标 | 口径与有界标签 |
|---|---|
| `novarocks_backend_process_counted_live_bytes{band}` | small/tagged 的存活请求字节。tagged 含 8 B token，普通混合扩容含 24 B 尾部。 |
| `novarocks_backend_process_counted_operations_total{band,kind}` | alloc/dealloc/realloc/failure 事件，跨段是一次 realloc |
| `novarocks_backend_process_counted_requested_bytes_total{band,flow}` | 请求字节流量；含完整块跨段迁移，不是只有 process delta |
| `novarocks_backend_memory_attributed_bytes{band,class}` | tagged/r1_small × query/residual/service 的 signed 独立事实采样 |
| `novarocks_backend_memory_unattributed_bytes` | 无有效 owner 的 tagged 请求 |
| `novarocks_backend_memory_ledger_blind_spot_bytes` | small 进程请求减 R1 small；普通环境小对象无查询来源 |
| `novarocks_backend_memory_attribution_reconcile_bytes` | tagged 进程请求减全部 tagged lane（含 unattributed） |
| `novarocks_backend_memory_lane_records{class,production}` | 四类责任 × producing/sealed/stopped 的记录数 |
| `novarocks_backend_memory_lane_record_capacity`, `_high_water`, `novarocks_backend_memory_lane_records_draining` | 固定记录容量、采样扫描前缀与待回收数 |
| `novarocks_backend_memory_lane_record_segment_requested_bytes`, `novarocks_backend_memory_observation_metadata_bytes` | segment 请求 backing 与本 authority 观测控制估计；不等于 resident，不加入 S1 的资金 C |
| `novarocks_backend_memory_delivery_records{state}`, `novarocks_backend_memory_delivery_pins` | 原普通交付记录的总容量、已用过的槽、当前被持有的槽、带 backing 的槽、退休后仍带 backing 的槽及独立采样的 pin 数。 |
| `novarocks_backend_memory_delivery_metadata_requested_bytes` | 已请求的普通交付记录分段和静态索引字节。启动日志同时列出进程账本为记录池预留的容量。 |
| `novarocks_backend_memory_batch_threshold_bytes`, `_pinned_slots`, `_slot_balance_estimate_bytes` | Q=1 MiB、独立采样 pins 与 Q×pins，排除在途项 |
| `novarocks_backend_memory_attribution_faults_total{kind}` | 七类固定故障计数；观测不拒绝 SQL |
| `novarocks_backend_memory_attribution_sample_unixtime_seconds`, `_sequence_sum` | 采样时间与独立序号的 wrapping sum；不是一致快照或结清收据 |

`band`、`class`、`production`、`kind`、`flow` 均为固定枚举，不增加 query/account/origin 标签。纯 small 路径不读 TLS，≥512 B 请求的尾部保存下标/代次；free 按原来源扣回。R1 allocator-api 零尺寸没有物理事实，tagged 与 R1 small 对同一块只发布一份。

作用域完成后每槽余额 <Q，但在途分配无先验上界，Q×sampled pins 不能证明瞬时物理峰值或已结清。signed 盲区/对账可以暂时为负，不能 clamp 为零；孤立的对账非零也不能判为缺陷。停止 lane 生产仍保留执行中 Query；真正 Work teardown 才转 Residual。U=ΣC_query 不包含来源诊断，root C/N 不因重分类下降，真实释放和闲置授权归还另计。RSS/cgroup/jemalloc 读数保持独立，不能和请求/责任事实相加。

以下 Prometheus 规则是故障提示示例，阈值与路由由部署 owner 决定；先按 instance 看原值、采样进展和退出证据。残留增长只记诊断，不能据此自动 kill 已退出查询。

```yaml
groups:
  - name: novarocks-memory-attribution
    rules:
      - alert: NovaRocksResidualMemoryGrowth
        expr: increase(novarocks_backend_memory_attribution_faults_total{kind="residual_growth"}[5m]) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Residual allocation growth on {{ $labels.instance }}"
      - alert: NovaRocksAttributionCoverageFailure
        expr: increase(novarocks_backend_memory_attribution_faults_total{kind=~"binding_failure|record_exhaustion|generation_exhaustion|scope_refusal"}[5m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "Allocation attribution coverage degraded on {{ $labels.instance }}"
      - alert: NovaRocksAttributionLifetimeFault
        expr: increase(novarocks_backend_memory_attribution_faults_total{kind=~"orphan|reclaim_nonzero"}[5m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "Allocation attribution lifetime fault on {{ $labels.instance }}"
```

unsafe 的地址、别名和生命周期要求继续由模型/Miri 与静态复核承担；指标可读、原生场景通过或 smoke 不代替它们。当前阶段仅维护功能与数据正确性，旧内存测量入口已退出，不作 Linux 性能达标结论。详见 [memory 核心边界](../development/memory-boundary.md) 与 [memory tests](../../../novarocks/memory/tests/README.md)。

## Native trust 与传输选择

每个 deployable FE/BE role 都必须配置相同的 `[native_trust]`。它要求
`deployment_id` 和至少 32 bytes 的 shared secret；secret 推荐以
`openssl rand -base64 32` 生成，并通过每台主机受保护的
`NOVAROCKS_NATIVE_SHARED_SECRET` 环境变量供 Server 在启动时解析。不要将 production
secret 提交到 TOML、shell history 或日志。

未写 `[native_trust.transport]` 时是 **authenticated h2c**：每个 Native RPC 都必须有
短期 HS256 deployment JWT，但 protobuf body 仍是 plaintext。它只适用于明确可信、没有
被动监听和主动中间人的内部网络。需要保密性、transport integrity 或 server endpoint
cryptographic identity 时，所有 role 必须一起切换到 `automatic` 或 `pem` TLS 1.3。精确
TLS profile、证书要求、DNS/IP identity、轮换和故障 runbook 见
[Native trust、JWT 与可选 TLS](native-trust.md)。Trino 客户端 HTTP 与 management HTTP 不受
`[native_trust]` 保护。

## 验证集群

在 FE 主机上使用 Trino CLI 连接，SQL 仍采用 NovaRocks 当前方言：

```bash
trino --server http://127.0.0.1:8080 --user root --execute 'SELECT 1'
```

`--catalog lake --schema sales` 可把 catalog/schema 名称带入每条语句；服务端只在实际使用名称时解析存在性。
CLI 按响应头应用 `USE` / `SET` 产生的会话变化。客户端必须沿 `nextUri` 消费至结束页：最后一个数据页仍带 `nextUri`，
下一次请求才确认它；重试同一 token 得到相同响应，`DELETE nextUri` 请求取消查询。

HTTP 入口观察可使用以下两项；它们不证明 BE 已经获得调度资格：

```bash
curl --noproxy '*' -fsS http://127.0.0.1:8080/v1/info
curl --noproxy '*' -fsSI http://127.0.0.1:8080/v1/statement
```

采用 Trino 客户端协议不扩展 SQL 方言、时间语义、元数据查询、预编译语句或多语句事务。
Trino 呈现对宽整数、无符号整数、opaque 与精度大于 38 的 decimal 在规划期具名拒绝；DDL 与会话语句提供 `updateType`，
没有真实逻辑写计数时不填 `updateCount`。

查看后端：

```bash
curl --noproxy '*' -fsS "http://<fe-management-host>:<server.http_port>/v1/frontend/backends"
```

使用 FE 的管理 HTTP 端口 `[server].http_port`。响应的 `backends` 数组包含每个 BE 的
`process_id`、`endpoint`、`identity_verified` 与 `eligible`；`endpoint` 为 Data endpoint。
至少应有一个 BE `eligible=true` 后再执行查询。

执行最小查询：

```sql
SELECT 1;
```

如果集群连接了 external Iceberg catalog，再执行一条真实表查询，确认 FE 调度、BE 执行和外部存储访问均可用。配置了 Paimon catalog 时，确认 catalog 投影保留、目录及读取操作返回 `Unsupported`。Paimon 的恢复条件与恢复后的外部 GC/expiration 保留前提见 [Paimon Connector（读取暂停）](../connectors/paimon.md)。

## 配置与管理 BE

每个 BE 使用自己的 deployable config，并指向同一个 FE Native endpoint：

```toml
[cluster]
role = "be"
frontend_endpoint = "fe.native.example:9080"
backend_announce_interval_ms = 1000
backend_announce_initial_backoff_ms = 100
backend_announce_max_backoff_ms = 2000
```

BE 每次启动生成新的 UUIDv7 process identity，并向 `[cluster].frontend_endpoint` 指定的
FE 原有 Native gRPC listener announce。不可变 descriptor 同时携带准确 Data endpoint、
mandatory Control endpoint、deployment/build/compatibility 与 preparation positions；
BE advertised Control 不依赖可选的 bounded-root 支持字段。

FE 按该 descriptor 的 Control endpoint 反向 `Heartbeat`，并比较完整 descriptor。
Data 或 Control endpoint 漂移都不能通过 exact heartbeat verification；同一 process
identity 的不同 descriptor announce 也会拒绝。二者完全一致才调度新查询。
管理 API `GET /v1/frontend/backends` 只读展示 process identity、lease、identity verification、reported state、compatibility 和 derived `eligible`。`ADD BACKEND`、`DROP BACKEND`、`[cluster].backends` 均不是产品接口。

## 启停顺序

推荐启动顺序：

1. 启动对象存储、catalog、HDFS 等外部依赖。
2. 启动 FE 节点，等待 `NOVAROCKS_READY role=fe trino_port=...`。
3. 启动所有 BE 节点，等待 `NOVAROCKS_READY role=be` 及管理 API 中 `eligible=true`。
4. 访问 FE 管理 API `GET /v1/frontend/backends`，核对全部预期 BE。
5. 执行最小查询和一条真实数据查询。

推荐停止顺序：

1. 在 LB/Gateway 中 external deactivate 旧 FE，先停止把新连接路由到它。
2. 对旧 FE 发送 `SIGTERM`。它会立即拒绝新 statement/background work，保留已准入 attempt 最多
   300 秒；management `/livez` 在 drain 中仍为 200，`/readyz` 变为 503。
   Trino 拒绝新的 `POST`，已登记但尚未执行的查询在首次 `GET` 时同样得到 `SERVER_SHUTTING_DOWN`；
   执行中的查询继续响应取页、取消与心跳，直到结算或原排空期限到达。
3. 为 Pod 配置 `terminationGracePeriodSeconds: 360`：300 秒 drain + 30 秒 cleanup，外加 30 秒
   orchestrator margin。不要用短于该总预算的 preStop sleep 代替本地 drain。
4. FE 退出后再停止其 BE，或由外部 orchestrator 按 BE 自己的 drain 协议处理。

## 常见问题

| 现象 | 处理方式 |
| --- | --- |
| 管理 API 的 `backends` 数组为空 | 确认 BE 已启动、`frontend_endpoint` 指向 FE Native listener，且所有 role 的 Native trust 配置一致。 |
| BE 一直不 Eligible | 确认 FE 能访问 BE 的两个 advertised endpoint，特别是 Heartbeat 的 Control 端口；检查 announce 与完整 heartbeat descriptor、process identity 和 build diagnostics。 |
| `Unauthenticated` 或 native trust startup failure | 检查每个 FE/BE 的 `deployment_id`、environment-resolved secret 与 transport mode 完全一致；不要为恢复连接而删除 `[native_trust]`。 |
| TLS handshake / certificate failure | 所有 role 必须使用同一 TLS mode；检查 advertised IP/DNS reference 与 certificate SAN，PEM mode 还要检查显式 trust roots。 |
| Trino 返回 HTTP 403/401 | 使用允许的本机 Host，核对 CLI `--user` 与 FE 配置用户；远程访问通过本机客户端或 SSH tunnel。 |
| Trino 返回 `ABANDONED_QUERY` | 客户端超过 `trino_client_timeout_ms` 没有拉取或心跳；这与查询执行超时不同。 |
| 查询报 `role=fe: no live backend available` | 当前 FE 没有可调度的 live BE；先恢复或注册 BE。 |
| FE 启动时提示缺少 catalog source | StaticFile mode 必须提供可读、完整的 snapshot file；DynamicStateStore mode 必须配置 `[state_store]`。不要使用 core metadata 或内存 registry 作为 fallback。 |
| BE 启动时配置校验失败 | `role=be` 必须配置 `[cluster].frontend_endpoint` 和非零独立 `[server].control_grpc_port`，且不能配置 FE heartbeat 或 lease 设置。 |
| Native 或 management endpoint 冲突 | 让 FE Trino、FE Native gRPC、FE management HTTP、BE Data gRPC、BE Control gRPC、BE management HTTP 使用不重叠的 bind endpoint；同时检查 wildcard bind。 |
| 启动拒绝 Native descriptor baseline | 检查 BE soft `RLIMIT_NOFILE` 至少 1024、FE 至少 2048；在启动环境设置，不依赖 Server 自动提高。 |
| `/metrics` 在 gRPC port 不可用 | 改访问对应 role 的 `[server].http_port`；metrics 使用 role-local registry，不会跨 FE/BE 混合。 |

### MEM-1-M07 配置迁移

`[runtime.frontend_workload]` 中的 `control_bytes`、`per_scope_bytes` 已退役，旧键会报配置错误。FE 使用计数准入与原结果窗口；不再从进程内存上限派生通用 LRA result budget。进程 MemoryAuthority 的控制 floor 使用 `[runtime.memory].control_bytes`，默认保持 64 MiB，FE/BE 进程启动仍在 work account 之前安装该保护。需要调整控制 floor 的部署应把原控制值移到新位置；`per_scope_bytes` 无替代 FE 配置。

BE 的 `[runtime.memory].query_max_memory_per_node_bytes` 设置一个查询尝试在该节点的字节上限。显式值必须大于零且不超过该 BE 的配置治理容量。缺省值为配置治理容量的四分之一，按字节向下取整。例如，配置治理容量为 512 MiB 时，缺省查询上限为 128 MiB。会话 `query_mem_limit` 可以调低本次尝试在各 BE 的有效上限。节点在建立 Participation 时固定该尝试的上限，所有本地 Task 和独立生产工作共用这份账本。传输服务自己的编码缓冲仍由 `headroom_bytes` 覆盖。见 [ADR-0280](../../adr/ADR-0280-be-query-memory-is-decided-by-the-original-work.md)。

### 原结果保留预算与大快照

`[runtime.frontend_workload].client_result_all_objects_bytes` 配置每个原 Client holder 的
保留预算，默认仍为 8 MiB（8388608 字节）。它组合到原 `ResultCapacityConfig.all_objects_bytes[0]`，
不新增资源所有者，不改变 Client 窗口位置、CPU、Local/Internal 容量或并发。完整系统快照在同一个
原 Root 下按实际字节计费；拆成更多批次不能减少整份快照的累计保留量。复制或编码时仍支付
old+new 实际共存峰，最后真实别名退出后才归还。配置必须非零，保留实际表示范围与 checked 算术，
不按历史 profile 设等值门或额外最大值。Native 操作回复不接入这个结果预算。

BE 的 `[runtime].result_retained_bytes_per_root` 默认仍为 16 MiB（16777216 字节），
`result_retained_bytes_per_process` 默认仍为 4 GiB（4294967296 字节）。每 Root 预算必须非零且
不大于进程预算；原 `WorkerResultRetainedLimits`、实际授予、计费与背压继续生效。整 Root 同时
保管 Arrow 输入、hydrate、scratch、元数据和输出段，不能与一份 wire payload 的长度上限比较。
该错误启动比较已删除，实际报文长度及其余 Root renderer / typed IPC 政策保持各自边界。

已计划的大名称 listing 及取消场景使用下面的显式资源输入；它们不是产品默认值、最小所需预算、
新的能力上限或物理内存上界：

| 角色与原配置 | 场景输入 | 依据与责任 |
|---|---|---|
| FE `runtime.frontend_workload.client_result_all_objects_bytes` | 201326592（192 MiB） | 原 Client 大快照组件正例使用的输入；继续同 Root 实际计费 |
| 每个 BE `runtime.result_retained_bytes_per_root` | 268435456（256 MiB） | 原 Native 结果支持 geometry 的 Root 报价，覆盖输入与 hydrate 各 96 MiB、2 MiB scratch、1 MiB 元数据及有限分段/发送持有 |
| 每个 BE `runtime.result_retained_bytes_per_process` | 4294967296（4 GiB） | 原进程预算，未从名称或 wire 字节数重新估算 |

在原 1FE+3BE 场景记录 FE 与全部 BE 的有效配置；取消场景保留其 worker 覆盖，合并 overlay 时
不要重复定义同一张 TOML 表。验证仍须经原 Native 路径实际返回并逐项核对 257 个完整名称：
256 个各 64 KiB，另一个 1 字节，共 16777217 名称字节。COUNT、截短名称或组件正例不能代替该结果；
较小原预算下的类型化资源拒绝仍是资源事实，不能改写为成功。场景还保留原有取消、实际退出和
65537 行正例的独立断言。这些输入只说明场景的支持配置，不宣称原生运行或最终验收已经通过。

### FE 分布式执行容量

FE 的共用控制账本按进程及准确 `BackendProcessId` 申领 Native 传输条数和字节。队列字节与编码共存计费，普通工作受独立上限约束，为控制动作保留进展空间。进入 I/O 时归还纯队列阶段份额。实际 I/O 和 captures 退出后，原宿主归还同一次发送的剩余队列与编码份额。WC 继续提供排队输入、联合派发准入和原载荷保管。精确重放沿用冻结请求并为新发送代次重新准入。见 [ADR-0230](../../adr/ADR-0230-frontend-attempt-decisions-and-transport-custody.md)。

访问 FE management `/metrics` 时，`novarocks_frontend_control_runtime_transport_process` 显示进程各维度用量和上限，`novarocks_frontend_control_runtime_transport_keyed` 显示活跃 BE 进程键的对应值。归零键退出账本。抓取同时读取 `novarocks_frontend_control_runtime_observation_available`，账本样本不可用时忽略该次缺失。容量等待指标只反映原登记和释放唤醒，实际准入仍以原请求重试为准。

FE 默认将每个依赖域的累计保管上限设为 12 GiB，将原 Native 进程发送队列的累计字节上限设为 1 GiB。前者包含尚未交付的结果、写入和清理责任；后者覆盖排队及已接收发送的原始字节。它们是准入上限，不是启动时预分配量，也不代表进程 RSS 上限。默认支持目标是至少 8 个完整依赖域，同时保留前台与收尾操作的保护空间；实际支持界由启动时各资源作者的完整报价和物理容量共同验证。

依赖域来自真实选中的 Provider、存储和 Native endpoint，数量不等于 BE 数。同一 BE 的 Data 与 Control endpoint 可能分别形成依赖域。计划使用的完整集合超过当前支持界时，会明确拒绝；系统不会丢弃域、猜测单机数量或自动提高显式配置。

可通过正常部署配置覆盖这两项：

```toml
[runtime]
task_backend_max_queued_bytes = 1073741824

[runtime.frontend_workload.dependency_custody]
retained_payload_bytes = 12884901888
```

较低的显式值仍按原值执行，可能减少可支持的完整依赖域数量或拒绝相应动作。部署调大上限时，应同时检查完整保管、Native 队列字节与位置、元数据、计算和未交付写入责任；只提高保管字节不能补足物理队列。新默认允许更多累计保管暴露，满载时仍由全局、每域及各执行类别的原准入保护限制。
