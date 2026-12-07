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

分布式部署将 NovaRocks 的协调节点和计算节点拆分为不同进程。FE 角色提供 Trino HTTP 客户端入口、SQL 解析、优化和 fragment 调度；BE 角色通过独立的 Data 与 Control gRPC listener 执行 fragment 和处理控制请求。

该模式不依赖 StarRocks FE。当前 Server 的封闭 provider manifest 保留 Iceberg 与 Paimon；Iceberg 保留现有读写能力。Paimon 保留注册、catalog 配置与投影，目录和读取操作返回 `Unsupported`，不进入 pure catalogue。恢复须等待 paimon-rust 及其依赖支持 Arrow 60 与 zstd 0.14，并重新满足 ADR-0138 的授权读取边界，见 [ADR-0204](../../adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md)。StarRocks 已废弃，没有 active read capability，旧 `[connector.starrocks]` 配置会在启动解析阶段明确失败。

## 部署拓扑

典型拓扑如下：

```text
Trino client
  |
  v
NovaRocks role=fe
  |  Authenticated self-registration + FE-pull exact heartbeat verification
  v
NovaRocks role=be  +  NovaRocks role=be  +  ...
```

角色说明：

| 角色 | 作用 | 对外端口 |
| --- | --- | --- |
| `fe` | 接收客户端语句，解析 SQL，优化计划，调度 fragment 到后端 | Trino HTTP：`novarocks.local-client.port`；协调回报 gRPC：`novarocks.internal-communication.port`；FE 主 HTTP：`http-server.http.port` |
| `be` | 执行 FE 下发的 fragment，处理 exchange、结果回传和 lifecycle control | Data gRPC：`novarocks.internal-communication.port`；Control gRPC：`novarocks.internal-communication.control-port`；BE 主 HTTP：`http-server.http.port` |

## 前提条件

- FE 和 BE 使用同一发布版本的 NovaRocks。发布方应确保每个生产标签只对应一份发布内容。
- FE 节点可以访问每个 BE 的 advertised Data 与 Control endpoint；BE 之间可以访问对方的 advertised Data endpoint。
- BE 节点可以访问 FE 的 `novarocks.internal-communication.port`，用于 announce 与 coordinator report；FE 不为这些请求新增 BE Control listener。
- 所有 FE/BE 配置共享同一 `node.environment`、`internal-communication.shared-secret` 和传输模式。内部通信使用 JWT，可加 TLS 1.3。
- 所有 BE 节点都能访问相同的数据源、对象存储和 catalog。
- 如果使用静态对象存储绑定，相关 FE/BE 节点须配置覆盖各自用途的访问域、endpoint 和 path-style；REST Catalog 的 vended 执行材料由实际签请求的 BE 按需取得：
  BE 用 catalog 定义中 `DataCredentialVending` 绑定所指的本地身份认证，按 FE 冻结的公开路由上下文（完整请求地址与公开路由请求头）发出请求，因此每个 BE 都须能访问 FE 会话实际使用的 REST 地址（含 `/v1/config` 的 `overrides.uri`）与服务端给出的凭证端点，且不经重定向。
- 每个角色从自己的静态角色目录加载 catalog。开发构建支持显式 `catalog.management=dynamic`；FE 同时配置 `catalog.store=memory`。
  FE 的 SQLite StateStore 保留 FE 领域状态。外部 orchestrator 管理 BE 生命周期，FE 在重启后通过 BE announce 和主动 heartbeat 重建 observed registry。SQLite 适用于单 active FE。

## 编译 NovaRocks

构建一次 release 并分发给 FE 和全部 BE。运行 `novarocks --build-info` 可核对 `node_version`，FE 用同一个发布版本字符串判断 BE 能否参与放置。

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

每个 BE 有独立的角色目录。示例中的 `be-1/config.properties` 选择 worker，
设置主 HTTP 并引用本角色获得的共享秘密。

```properties
coordinator=false
http-server.http.port=8040
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
```

`be-1/node.properties` 冻结安装标识、通告地址和角色工作根。

```properties
node.environment=analytics_prod
node.id=analytics-be-1
node.data-dir=/var/lib/novarocks/be-1
node.internal-address=10.0.0.11
node.bind-ip=0.0.0.0
```

`be-1/novarocks.properties` 配置独立的 Data 与 Control 端口，以及
BE 宣告使用的 FE endpoint。Control 端口须显式给出非零值。

```properties
novarocks.internal-communication.port=9080
novarocks.internal-communication.control-port=9081
novarocks.internal-communication.frontend-endpoint=fe.native.example:9080
novarocks.runtime.internal-communication-ingress.worker-threads=8
novarocks.runtime.internal-communication-ingress.max-blocking-threads=64
novarocks.runtime.internal-communication-ingress.ordinary-running=8
novarocks.runtime.internal-communication-ingress.ordinary-waiting=8
novarocks.runtime.internal-communication-ingress.control-worker-threads=4
novarocks.runtime.internal-communication-ingress.control-running=4
novarocks.runtime.internal-communication-ingress.control-waiting=4
novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.control-request-max-bytes=1048576
novarocks.runtime.internal-communication-ingress.control-response-max-bytes=67108864
```

同一 BE 通告地址上的 Data 与 Control 使用各自的端口。NAT 可分别用
`novarocks.internal-communication.advertise-port` 与 `novarocks.internal-communication.advertise-control-port` 配置。
未指定映射时，通告端口取各自的绑定端口。使用 `novarocks.internal-communication.bind-ip` 可为 RPC
监听单独指定绑定地址。端口冲突取决于地址族、地址覆盖和端口。

RPC ingress 的 BE 容量按 listener 生效。BE 的 `config.properties` 中，
`exchange.max-buffer-size` 设置每个接收实例的线路字节窗口，`sink.max-buffer-size` 设置每个 Task
的发送留存软阈值，两项默认均为 `32MB`。空窗口可为首个完整 Unit 授信，即使该 Unit 大于配置窗口。
发送留存达到阈值时，生产者等留存释放后再开始下一次编码。数据消息仍受 ordinary request 上限约束。
Control 有自己的 Tokio runtime、线程及运行与等待资格。

RPC endpoint 由唯一的 RPC method manifest 决定，认证后在读取 request body 和调用
handler 前拒绝错误域，不转发到另一条 listener：

| BE endpoint | 接受的方法 |
| --- | --- |
| Data | `ApplyTaskOperations`、`SubscribeTaskStatus`、`FetchRootResult`、`FetchTaskDynamicFilters`、`GetFinalTaskInfo`、`PruneCatalogs`、`DeliverExchangeUnit`、`RegisterExchangeDemand`、`SubscribeExchangeGrants`、`TransmitRuntimeFilterEnvelope` |
| Control | `ApplyTaskControlOperations`、`Heartbeat` |

同一 Data 连接上，`DeliverExchangeUnit` 使用普通入口资源，`RegisterExchangeDemand` 与
`SubscribeExchangeGrants` 的建立使用 Exchange 控制入口资源。空流的 End 通过
`RegisterExchangeDemand` 发送。订阅建立完成后归还短执行位，响应流随实际连接寿命计量。

`AnnounceBackend` 发到 FE 原有 RPC endpoint；已退役的 `FetchResult`、`FetchTaskResult` 和 `Exchange`
不因换一个端口而恢复。FE 每个已准入 attempt 冻结完整 BE descriptor，再按具体 RPC method
选择其中的 Data 或 Control endpoint，不重新查询 membership，也不在 Control 缺失时拨 Data。
消息尺寸门位于 protobuf 对象构造之前，Worker 的 Context reservation 仍是另一道
独立门。等待资格可以设为零；`ordinary_running` 不得超过
`max_blocking_threads`，`control_running` 不得超过 `control_worker_threads`，
control 请求/响应上限也不得超过各自 ordinary 上限。Server 在启动前验证这些关系。
四个 `*_request_max_bytes` / `*_response_max_bytes` 按具体 RPC 方法生效；示例中的 64 MiB 是默认值，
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
./target/release/novarocks standalone --role be --etc-dir ./be-1
```

启动成功后会输出：

```text
NOVAROCKS_READY role=be grpc_port=9080 control_grpc_port=9081 advertise_host=10.0.0.11 pid=<pid> http_port=8040 node_id=analytics-be-1 environment=analytics_prod
```

BE readiness marker 在两条 advertised endpoint 的启动就绪检查成功后发布；其中两个
`*_grpc_port` 是本地 bind 端口，不能替代 NAT 后的 advertised port。`role=be` 不提供
客户端 SQL 端口。所有角色均拒绝 `--port`；端口由对应角色目录配置。

从各角色的 catalog 声明安装读取 Iceberg/S3 所需的本机配置。静态绑定须使
FE metadata 用途和 BE execution 用途分别获得
覆盖所需资源的访问权；这不要求两种用途共享 secret。REST Catalog 的 vended 材料
由签请求的 BE 本地 `StorageAuthority` 按需取得和续期。FE 随凭证租约公告取得路径：
两条路径（凭证端点、load-table）都携带 FE 从自己唯一的 catalog 会话冻结的公开路由上下文，
即完整请求地址与公开路由请求头（catalog 定义的 `header.*`，以及
`iceberg.rest.server-routing-headers` 声明过的服务端下发请求头），load-table 路径另带表身份与
期望的表 UUID；其中从不包含令牌、client secret 或任何其他认证材料。BE 用自己的
`DataCredentialVending` 身份认证，不建立自己的 catalog 会话，也不请求 `/v1/config`。
FE 无法形成路由上下文时（缺少 `DataCredentialVending` 绑定、服务端下发了未声明的请求头、
超出数量或字节上限）在派发之前拒绝查询。fragment 只携带文件、
split 和 catalog 标识，不携带凭据；不能把只存在于 FE 内存中的
catalog 配置或 FE metadata secret 当作 BE 的执行材料。见
[ADR-0151](../../adr/ADR-0151-credential-renewal-is-driven-by-the-consumer.md) 与
[ADR-0175](../../adr/ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md)。

FE 和 BE 分别解析自己的启动快照。凭据通过所选 namespace 引用本机材料，发布新材料后
重启受影响的角色。fragment 继续携带准确的 catalog 版本与执行输入。

## 配置 FE 节点

FE 启动 协调回报 与成员宣告监听，并通过主 HTTP 提供探针和管理读取。
FE 重启后，存活的 BE 重新宣告，FE 通过精确心跳与清单验证恢复放置资格。

`fe/config.properties` 包含 FE 的公共属性。

```properties
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8040
query.client.timeout=5m
query.max-length=1000000
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
```

`fe/node.properties` 使用与各 BE 相同的 `node.environment`、独立的 `node.id`，
并按 FE 部署选择 `node.data-dir`、`node.internal-address` 与 `node.bind-ip`。

`fe/novarocks.properties` 指定本机客户端、RPC 端口和本地状态库。

```properties
novarocks.internal-communication.port=9080
novarocks.local-client.port=8080
novarocks.local-client.user=root
novarocks.state-store.cluster-id=production-cluster
novarocks.state-store.path=meta/fe-state-store.sqlite
novarocks.runtime.internal-communication-ingress.worker-threads=8
novarocks.runtime.internal-communication-ingress.max-blocking-threads=64
novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.control-request-max-bytes=1048576
novarocks.runtime.internal-communication-ingress.control-response-max-bytes=67108864
novarocks.cluster.heartbeat-interval-ms=1000
novarocks.cluster.heartbeat-timeout-retries=3
novarocks.cluster.backend-announce-lease-ttl-ms=5000
```

RPC ingress 的 FE 设置连接 report runtime，并提供 RPC 客户端消息长度上限。
将消息上限与 BE 一起部署，结合 transport 队列、BE Task 准备和结果窗口核对实际容量。

匹配的 catalog 定义和通过认证及清单验证的实际 BE 一起决定片段放置。SQLite 继续保管 FE 本地应用状态。为每个角色安装实际使用的 Iceberg 定义和本机授权，见[角色本地 catalog 部署](catalogs.md)。Iceberg 支持持久表读写。Paimon 保留 catalog 配置及投影，目录和读取能力暂停。

启动 FE：

```bash
NO_PROXY=127.0.0.1,localhost \
./target/release/novarocks standalone --role fe --etc-dir ./fe
```

启动成功后会输出：

```text
NOVAROCKS_READY role=fe trino_port=8080 pid=<pid> http_port=8040 node_id=analytics-fe environment=analytics_prod
```

FE 的 Trino 客户端入口固定绑定 `127.0.0.1`。
`novarocks.local-client.port=0` 由 OS 分配端口，以本次 READY 的值为准。
`novarocks.local-client.user` 缺省为 `root`。 `query.client.timeout` 缺省五分钟，
约束同一查询两次客户端请求的间隔。 `HEAD nextUri` 也刷新间隔。单次响应有 30 秒写出期限，
超时后客户端可重试原页。 `query.max-length` 缺省 1,000,000 UTF-16 code units，
允许值为 0 至 1,000,000,000，超限返回 `QUERY_TEXT_TOO_LARGE`。

Trino 请求的 Host 必须是 `localhost`、`127.0.0.1` 或 `[::1]`（可带数字端口），否则返回 403；语句请求的 `X-Trino-User`
必须等于配置用户，否则返回 401。生成 `nextUri` 时保留本机名称及显式端口，并将数字端口规范化。
该入口没有客户端 TLS 或非空认证；内部通信认证仅适用于进程间 RPC。如果从其他主机使用客户端，可通过 SSH tunnel 连接 FE 本机入口：

```bash
ssh -L 18080:127.0.0.1:8080 user@fe-host
```

随后客户端连接 `http://127.0.0.1:18080`，请求 Host 仍为允许的本机名称；远端身份与通道保护由 SSH 提供。

## 内部通信握手资格与文件描述符基线

BE 进程的握手准入按 Data 32、Control 8 独立计数，同类的实际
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

当前 BE 内部通信的文件描述符预算是 Data 518 + Control 20 + 2 listener + 2 accepted refusal
transient，共 542 个 socket positions；1024 基线留下 482 的算术余量。查询和比较本身不
预留这些 FD，也不证明 Connector、普通文件、OS scheduler 或其他进程内使用者已取得
独立 FD headroom。FE 的 2048 是本角色 operational baseline，不由 BE 的 542 推导。

## 内部通信入口容量与观测

BE management HTTP 的 `/metrics` 或 `/metrics?type=json` 提供当前 RPC 准入的具名读数。
`novarocks_backend_rpc_ingress_slots{class,phase,dimension}` 可比较 ordinary/control
的 running/waiting `used` 与 `limit`；`novarocks_backend_rpc_response_backings`
显示仍持有资格的 body/DATA backing，
`novarocks_backend_worker_node_resources{resource}` 显示原 Worker 账本仍持有的
任务、准备与请求额度，以及 Context 元数据数量；Context 数量不是准入上限。
`novarocks_backend_rpc_ingress_oldest_wait_since_unixtime_seconds`、
`novarocks_backend_rpc_ingress_last_progress_unixtime_seconds` 与拒绝/等待累计计数辅助
判断门是否在推进。`novarocks_backend_rpc_async_first_poll_lag_seconds` 与
`novarocks_backend_rpc_blocking_queue_wait_seconds` 分别观察 async 首次调度与仍由
exchange、RF、catalog、heartbeat 使用的 blocking 排队。Task 协议控制由共用控制面推进；
旧独立控制线程及其 `novarocks_backend_rpc_control_queue_wait_seconds` 指标已退役。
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

unsafe 的地址、别名和生命周期要求继续由模型/Miri 与静态复核承担；指标可读、分布式场景通过或 smoke 不代替它们。当前阶段仅维护功能与数据正确性，旧内存测量入口已退出，不作 Linux 性能达标结论。详见 [memory 核心边界](../development/memory-boundary.md) 与 [memory tests](../../../novarocks/resource/memory/tests/README.md)。

## 内部通信认证与传输选择

同一部署的 FE 与 BE 配置相同的 `node.environment` 和
`internal-communication.shared-secret`。使用密码学随机数生成至少 32 字节随机材料，
通过本机凭据引用供每个角色启动时解析。

`novarocks.internal-communication.transport` 缺省为 `h2c`，通过部署 JWT 认证。需要 TLS 1.3 时
整组使用 `automatic` 或 `pem`。RPC 证书、精确 IP/DNS reference 与轮换要求见
[RPC trust、JWT 与可选 TLS](internal-communication.md)。

## 升级集群

- 整组重启。先停用当前部署的新查询入口并等待已有查询完成，再停止 FE 和 BE。用同一新版本启动所有角色，等待 FE 的 `/cluster-readyz` 返回 200，并核对预期 BE 都已可调度，然后恢复客户端路由。
- 外部蓝绿。新旧部署各用独立发现端点和部署共享秘密。先等待新集群 `/cluster-readyz` 返回 200 并核对预期 BE，再在负载均衡器或 Trino Gateway 激活新集群，确认已健康且可路由。随后停用旧集群的新查询路由，让已提交查询的后续请求按 query id 回到原 FE。确认原部署排队与运行查询归零后关停。详见[蓝绿排空](disposable-frontend.md#probes-与蓝绿-drain)。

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
curl --noproxy '*' -fsS http://127.0.0.1:8040/v1/info
curl --noproxy '*' -fsSI -H 'X-Trino-User: root' http://127.0.0.1:8080/v1/statement
```

采用 Trino 客户端协议不扩展 SQL 方言、时间语义、元数据查询、预编译语句或多语句事务。
Trino 呈现对宽整数、无符号整数、opaque 与精度大于 38 的 decimal 在规划期具名拒绝；DDL 与会话语句提供 `updateType`，
没有真实逻辑写计数时不填 `updateCount`。

检查集群就绪与 BE 成员。版本不符时，查看管理行中的 `version_status`、`node_version` 和 FE 告警。

```bash
curl --noproxy '*' -fsS "http://<fe-host>:8040/cluster-readyz"
curl --noproxy '*' -fsS -H 'X-Trino-User: operator' "http://<fe-host>:8040/v1/frontend/backends"
```

使用 FE 的主监听端口 `http-server.http.port` 并提供管理读取用户。响应的 `backends` 数组包含每个 BE 的
`process_id`、`endpoint`、`identity_verified` 与 `eligible`；`endpoint` 为 Data endpoint。
至少应有一个 BE `eligible=true` 后再执行查询。

执行最小查询：

```sql
SELECT 1;
```

如果集群连接了 external Iceberg catalog，再执行一条真实表查询，确认 FE 调度、BE 执行和外部存储访问均可用。配置了 Paimon catalog 时，确认 catalog 投影保留、目录及读取操作返回 `Unsupported`。Paimon 的恢复条件与恢复后的外部 GC/expiration 保留前提见 [Paimon Connector（读取暂停）](../connectors/paimon.md)。

## 配置与管理 BE

每个 BE 使用自己的 deployable config，并指向同一个 FE RPC endpoint：

```toml
[cluster]
role = "be"
frontend_endpoint = "fe.native.example:9080"
backend_announce_interval_ms = 1000
backend_announce_initial_backoff_ms = 100
backend_announce_max_backoff_ms = 2000
```

BE 每次启动生成新的 UUIDv7 process identity，并向 `[cluster].frontend_endpoint` 指定的
FE 原有 gRPC listener announce。不可变 descriptor 同时携带准确 Data endpoint、
mandatory Control endpoint、deployment ID、build identity、发布版本与 preparation positions；
BE advertised Control 不依赖可选的 bounded-root 支持字段。

FE 按该 descriptor 的 Control endpoint 反向 `Heartbeat`，并比较完整 descriptor。
Data 或 Control endpoint 漂移都不能通过 exact heartbeat verification；同一 process
identity 的不同 descriptor announce 也会拒绝。只有确认同版本并通过 catalog 核对的 BE 可承接新查询。
管理 API `GET /v1/frontend/backends` 展示 process identity、lease、identity verification、reported state、发布版本、版本状态和 `eligible`。`ADD BACKEND`、`DROP BACKEND`、`[cluster].backends` 均不是产品接口。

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
| 管理 API 的 `backends` 数组为空 | 确认 BE 已启动、`frontend_endpoint` 指向 FE RPC listener，且所有角色的内部通信配置一致。 |
| BE 一直不 Eligible | 确认 FE 能访问 BE 的两个 advertised endpoint，特别是 Heartbeat 的 Control 端口；检查 announce 与完整 heartbeat descriptor、process identity 和 build diagnostics。 |
| `Unauthenticated` 或内部通信配置导致启动失败 | 核对每个 FE/BE 的 `node.environment`、解析后的共享秘密与传输模式。 |
| TLS handshake / certificate failure | 所有 role 必须使用同一 TLS mode；检查 advertised IP/DNS reference 与 certificate SAN，PEM mode 还要检查显式 trust roots。 |
| Trino 返回 HTTP 403/401 | 使用允许的本机 Host，核对 CLI `--user` 与 FE 配置用户；远程访问通过本机客户端或 SSH tunnel。 |
| Trino 返回 `ABANDONED_QUERY` | 客户端超过 `trino_client_timeout_ms` 没有拉取或心跳；这与查询执行超时不同。 |
| 查询报 `role=fe: no live backend available` | 当前 FE 没有可调度的 live BE；先恢复或注册 BE。 |
| FE 启动时拒绝 catalog | 运行 `--print-config --format json` 核对角色中的 catalog 文件和引用。动态模式需要开发构建和 FE 的 `catalog.store=memory`。 |
| BE 启动时配置校验失败 | `role=be` 必须配置 `[cluster].frontend_endpoint` 和非零独立 `novarocks.internal-communication.control-port`，且不能配置 FE heartbeat 或 lease 设置。 |
| RPC 或 management endpoint 冲突 | 让 FE Trino、FE GRPC、FE management HTTP、BE Data gRPC、BE Control gRPC、BE management HTTP 使用不重叠的 bind endpoint；同时检查 wildcard bind。 |
| 启动拒绝 RPC 文件描述符基线 | 检查 BE soft `RLIMIT_NOFILE` 至少 1024、FE 至少 2048；在启动环境设置，不依赖 Server 自动提高。 |
| `/metrics` 在 gRPC port 不可用 | 改访问对应 role 的 `http-server.http.port`；metrics 使用 role-local registry，不会跨 FE/BE 混合。 |

### MEM-1-M07 配置迁移

进程 MemoryAuthority 的控制 floor 配置为
`novarocks.runtime.memory.control-bytes`，缺省 64 MiB。FE 使用计数准入与原结果窗口。
配置治理容量缺省为进程上界减去 `memory.heap-headroom-per-node`。BE 的 Work 上限
取治理容量的四分之一并按字节向下取整。例如 512 MiB 治理容量对应 128 MiB Work 上限。
BE 可显式设置 `query.max-memory-per-node` 约束本进程内同一查询的内存。FE 拒绝该键，跨进程查询保护缺口由有效配置报告说明。
见 [ADR-0282](../../adr/ADR-0282-be-query-memory-is-decided-by-the-original-work.md)。

### 原结果保留预算与大快照

`novarocks.runtime.frontend-workload.client-result-all-objects-bytes` 配置每个原 Client holder 的
保留预算，默认仍为 8 MiB（8388608 字节）。它组合到原 `ResultCapacityConfig.all_objects_bytes[0]`，
不新增资源所有者，不改变 Client 窗口位置、CPU、Local/Internal 容量或并发。完整系统快照在同一个
原 Root 下按实际字节计费；拆成更多批次不能减少整份快照的累计保留量。复制或编码时仍支付
old+new 实际共存峰，最后真实别名退出后才归还。配置必须非零，保留实际表示范围与 checked 算术，
不按历史 profile 设等值门或额外最大值。RPC 操作回复不接入这个结果预算。

BE 的 `novarocks.runtime.result-retained-bytes-per-root` 默认仍为 16 MiB（16777216 字节），
`novarocks.runtime.result-retained-bytes-per-process` 默认仍为 4 GiB（4294967296 字节）。每 Root 预算必须非零且
不大于进程预算；原 `WorkerResultRetainedLimits`、实际授予、计费与背压继续生效。整 Root 同时
保管 Arrow 输入、hydrate、scratch、元数据和输出段，不能与一份 wire payload 的长度上限比较。
该错误启动比较已删除，实际报文长度及其余 Root renderer / typed IPC 政策保持各自边界。

已计划的大名称 listing 及取消场景使用下面的显式资源输入；它们不是产品默认值、最小所需预算、
新的能力上限或物理内存上界：

| 角色与原配置 | 场景输入 | 依据与责任 |
|---|---|---|
| FE `novarocks.runtime.frontend-workload.client-result-all-objects-bytes` | 201326592（192 MiB） | 原 Client 大快照组件正例使用的输入；继续同 Root 实际计费 |
| 每个 BE `novarocks.runtime.result-retained-bytes-per-root` | 268435456（256 MiB） | 原结果支持 geometry 的 Root 报价，覆盖输入与 hydrate 各 96 MiB、2 MiB scratch、1 MiB 元数据及有限分段/发送持有 |
| 每个 BE `novarocks.runtime.result-retained-bytes-per-process` | 4294967296（4 GiB） | 原进程预算，未从名称或 wire 字节数重新估算 |

在原 1FE+3BE 场景记录 FE 与全部 BE 的有效配置；取消场景保留其 worker 覆盖，合并 overlay 时
核对每个角色实际生效的 Properties 胜者。验证仍须经原 RPC 路径实际返回并逐项核对 257 个完整名称：
256 个各 64 KiB，另一个 1 字节，共 16777217 名称字节。COUNT、截短名称或组件正例不能代替该结果；
较小原预算下的类型化资源拒绝仍是资源事实，不能改写为成功。场景还保留原有取消、实际退出和
65537 行正例的独立断言。这些输入只说明场景的支持配置，不宣称分布式运行或最终验收已经通过。

### FE 分布式执行容量

FE 的共用控制账本按进程及准确 `BackendProcessId` 申领 RPC 传输条数和字节。队列字节与编码共存计费，普通工作受独立上限约束，为控制动作保留进展空间。进入 I/O 时归还纯队列阶段份额。实际 I/O 和 captures 退出后，原宿主归还同一次发送的剩余队列与编码份额。WC 继续提供排队输入、联合派发准入和原载荷保管。精确重放沿用冻结请求并为新发送代次重新准入。见 [ADR-0230](../../adr/ADR-0230-frontend-attempt-decisions-and-transport-custody.md)。

访问 FE management `/metrics` 时，`novarocks_frontend_control_runtime_transport_process` 显示进程各维度用量和上限，`novarocks_frontend_control_runtime_transport_keyed` 显示活跃 BE 进程键的对应值。归零键退出账本。抓取同时读取 `novarocks_frontend_control_runtime_observation_available`，账本样本不可用时忽略该次缺失。容量等待指标只反映原登记和释放唤醒，实际准入仍以原请求重试为准。

FE 默认将每个依赖域的累计保管上限设为 12 GiB，将原进程 RPC 发送队列的累计字节上限设为 1 GiB。前者包含尚未交付的结果、写入和清理责任；后者覆盖排队及已接收发送的原始字节。它们是准入上限，不是启动时预分配量，也不代表进程 RSS 上限。默认支持目标是至少 8 个完整依赖域，同时保留前台与收尾操作的保护空间；实际支持界由启动时各资源作者的完整报价和物理容量共同验证。

依赖域来自真实选中的 Provider、存储和 RPC endpoint，数量不等于 BE 数。同一 BE 的 Data 与 Control endpoint 可能分别形成依赖域。计划使用的完整集合超过当前支持界时，会明确拒绝；系统不会丢弃域、猜测单机数量或自动提高显式配置。

可通过正常部署配置覆盖这两项：

```toml
[runtime]
task_backend_max_queued_bytes = 1073741824

[runtime.frontend_workload.dependency_custody]
retained_payload_bytes = 12884901888
```

较低的显式值仍按原值执行，可能减少可支持的完整依赖域数量或拒绝相应动作。部署调大上限时，应同时检查完整保管、RPC 队列字节与位置、元数据、计算和未交付写入责任；只提高保管字节不能补足物理队列。新默认允许更多累计保管暴露，满载时仍由全局、每域及各执行类别的原准入保护限制。
