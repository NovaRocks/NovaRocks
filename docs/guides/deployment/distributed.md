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

分布式部署将 NovaRocks 的协调节点和计算节点拆分为不同进程。coordinator 角色提供 Trino HTTP 客户端入口、SQL 解析、优化和 fragment 调度；worker 角色通过独立的 Data 与 Control gRPC listener 执行 fragment 和处理控制请求。

该模式不依赖 StarRocks coordinator。当前 Server 的封闭 provider manifest 保留 Iceberg 与 Paimon；Iceberg 保留现有读写能力。Paimon 保留注册、catalog 配置与投影，目录和读取操作返回 `Unsupported`，不进入 pure catalogue。恢复须等待 paimon-rust 及其依赖支持 Arrow 60 与 zstd 0.14，并重新满足 ADR-0138 的授权读取边界，见 [ADR-0204](../../adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md)。StarRocks 已废弃，没有 active read capability，旧 `[connector.starrocks]` 配置会在启动解析阶段明确失败。

## 部署拓扑

典型拓扑如下：

```text
Trino client
  |
  v
NovaRocks coordinator
  |  Workers announce their Control addresses over HTTP. The coordinator pulls their facts.
  v
NovaRocks worker  +  NovaRocks worker  +  ...
```

角色说明：

| 角色 | 作用 | 对外端口 |
| --- | --- | --- |
| `coordinator` | 接收客户端语句，解析 SQL，优化计划，调度 fragment 到后端 | 主 HTTP 或 HTTPS，同时接收 SQL 和公告 |
| `worker` | 执行 coordinator 下发的 fragment，处理 exchange、结果回传和 lifecycle control | Data gRPC：`novarocks.internal-communication.port`；Control gRPC：`novarocks.internal-communication.control-port`；worker 主 HTTP：`http-server.http.port` |

## 前提条件

- coordinator 和 worker 使用同一发布版本的 NovaRocks。发布方应确保每个生产标签只对应一份发布内容。
- coordinator 节点可以访问每个 worker 的 advertised Data 与 Control endpoint；worker 之间可以访问对方的 advertised Data endpoint。
- worker 节点可以访问 `discovery.uri` 配置的入口，直连 coordinator 主 HTTP 或经同生命周期的受信代理。
- 所有 coordinator/worker 配置共享同一 `node.environment`、`internal-communication.shared-secret` 和传输模式。内部通信使用 JWT，可加 TLS 1.3。
- 所有 worker 节点都能访问相同的数据源、对象存储和 catalog。
- 如果使用静态对象存储绑定，相关 coordinator/worker 节点须配置覆盖各自用途的访问域、endpoint 和 path-style；REST Catalog 的 vended 执行材料由实际签请求的 worker 按需取得：
  worker 用 catalog 定义中 `DataCredentialVending` 绑定所指的本地身份认证，按 coordinator 冻结的公开路由上下文（完整请求地址与公开路由请求头）发出请求，因此每个 worker 都须能访问 coordinator 会话实际使用的 REST 地址（含 `/v1/config` 的 `overrides.uri`）与服务端给出的凭证端点，且不经重定向。
- 每个角色从自己的静态角色目录加载 catalog。开发构建支持显式 `catalog.management=dynamic`；coordinator 同时配置 `catalog.store=memory`。
  外部 orchestrator 管理 worker 生命周期，coordinator 在重启后通过 worker announce 和主动 heartbeat 重建 observed registry。

## 生成安装包

构建一次 release 并分发给 coordinator 和全部 worker。运行 `novarocks --build-info` 可核对 `node_version`，coordinator 用同一个发布版本字符串判断 worker 能否参与放置。

推荐构建命令：

```bash
cargo build --release -p novarocks-server
tools/package-server.sh --binary target/release/novarocks --output novarocks-server.tar.gz
```

本地伪分布式验证时，也可以使用 debug 构建加快迭代：

```bash
cargo build
```

后续命令在解包的安装根下运行。本地开发可用 `./target/debug/novarocks` 执行相同命令。

## 配置 worker

每个 worker 有独立的角色目录。示例中的 `worker-1/config.properties` 选择 worker，
设置主 HTTP 并引用本角色获得的共享秘密。

```properties
coordinator=false
http-server.http.port=8040
discovery.uri=http://coordinator.native.example:8040
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
```

`worker-1/node.properties` 冻结安装标识、通告地址和角色工作根。

```properties
node.environment=analytics_prod
node.id=analytics-worker-1
node.data-dir=/var/lib/novarocks/worker-1
node.internal-address=10.0.0.11
node.bind-ip=0.0.0.0
```

`worker-1/novarocks.properties` 可独立配置 Data 与 Control 端口。两者缺省为 9080 和 9081。无需覆盖端口或写其他专有键时，可省去该文件。

```properties
novarocks.internal-communication.port=9080
novarocks.internal-communication.control-port=9081
novarocks.runtime.internal-communication-ingress.worker-threads=8
novarocks.runtime.internal-communication-ingress.max-blocking-threads=64
novarocks.runtime.internal-communication-ingress.ordinary-running=8
novarocks.runtime.internal-communication-ingress.ordinary-waiting=8
novarocks.runtime.internal-communication-ingress.control-worker-threads=4
novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.control-request-max-bytes=1048576
novarocks.runtime.internal-communication-ingress.control-response-max-bytes=67108864
```

同一 worker 通告地址上的 Data 与 Control 使用各自的端口。NAT 可分别用
`novarocks.internal-communication.advertise-port` 与 `novarocks.internal-communication.advertise-control-port` 配置。
未指定映射时，通告端口取各自的绑定端口。使用 `novarocks.internal-communication.bind-ip` 可为 RPC
监听单独指定绑定地址。端口冲突取决于地址族、地址覆盖和端口。

RPC ingress 的 worker 容量按 listener 生效。worker 的 `config.properties` 中，
`exchange.max-buffer-size` 设置每个接收实例的线路字节窗口，`sink.max-buffer-size` 设置每个输出缓冲
的发送留存软阈值，两项默认均为 `32MB`。空窗口可为首个完整 Unit 授信，即使该 Unit 大于配置窗口。
发送留存达到阈值时，生产者等留存释放后再开始下一次编码。数据消息仍受 ordinary request 上限约束。
Control 使用独立的 Tokio 运行时和线程。普通入口的运行与等待限制只约束普通请求。

RPC endpoint 由唯一的 RPC method manifest 决定，认证后在读取 request body 和调用
handler 前拒绝错误域，不转发到另一条 listener：

| worker endpoint | 接受的方法 |
| --- | --- |
| Data | `ApplyTaskOperations`、`SubscribeTaskStatus`、`FetchRootResult`、`FetchTaskDynamicFilters`、`GetFinalTaskInfo`、`PruneCatalogs`、`DeliverExchangeUnit`、`RegisterExchangeDemand`、`SubscribeExchangeGrants`、`TransmitRuntimeFilterEnvelope` |
| Control | `ApplyTaskControlOperations`、`Heartbeat` |

同一 Data 连接上，`DeliverExchangeUnit` 使用普通入口资源，`RegisterExchangeDemand` 与
`SubscribeExchangeGrants` 的建立使用 Exchange 控制入口资源。空流的 End 通过
`RegisterExchangeDemand` 发送。需求登记和授信使用控制侧阻塞线程，响应流随实际连接寿命计量。

worker 在 coordinator 主 HTTP 公告 Control 地址。coordinator 每个已准入 attempt 冻结完整 worker descriptor，再按具体 RPC method
选择其中的 Data 或 Control endpoint，不重新查询 membership，也不在 Control 缺失时拨 Data。
消息尺寸检查在构造 protobuf 对象之前执行。普通入口按实际工作量排队，
控制与 Root 请求各自使用原方法期限和报文限制。
四个 `*_request_max_bytes` / `*_response_max_bytes` 按具体 RPC 方法生效；示例中的 64 MiB 是默认值，
不是配置天花板。coordinator 客户端与 worker 入口应部署相同的消息上限；提高上限时同步调整两侧，并核对原请求
排队窗口能容纳最大请求与必要控制载体。旧的 Task 描述符额度配置不再使用，48 MiB 只作组批目标，
不能替代具体方法的有效线长限制。gRPC 的 32 位长度表示范围与 checked arithmetic 仍保留。

队列只控制排队的操作与请求字节。各类响应的在途引用独立跟踪，
不能用帧大小与并发上限的乘积估计进程内存上界。

启动 worker：

```bash
NO_PROXY=127.0.0.1,localhost \
bin/launcher run --etc-dir ./worker-1
```

启动成功后会输出：

```text
NOVAROCKS_READY role=worker grpc_port=9080 control_grpc_port=9081 advertise_host=10.0.0.11 pid=<pid> http_port=8040 node_id=analytics-worker-1 environment=analytics_prod process_id=<uuidv7> control_endpoint=10.0.0.11:9081
```

worker readiness marker 在两条 advertised endpoint 的启动就绪检查成功后发布；其中两个
`*_grpc_port` 是本地 bind 端口，不能替代 NAT 后的 advertised port。`worker` 不提供
客户端 SQL 端口。所有角色均拒绝 `--port`；端口由对应角色目录配置。

从各角色的 catalog 声明安装读取 Iceberg/S3 所需的本机配置。静态绑定须使
coordinator metadata 用途和 worker execution 用途分别获得
覆盖所需资源的访问权；这不要求两种用途共享 secret。REST Catalog 的 vended 材料
由签请求的 worker 本地 `StorageAuthority` 按需取得和续期。coordinator 随凭证租约公告取得路径：
两条路径（凭证端点、load-table）都携带 coordinator 从自己唯一的 catalog 会话冻结的公开路由上下文，
即完整请求地址与公开路由请求头（catalog 定义的 `header.*`，以及
`iceberg.rest.server-routing-headers` 声明过的服务端下发请求头），load-table 路径另带表身份与
期望的表 UUID；其中从不包含令牌、client secret 或任何其他认证材料。worker 用自己的
`DataCredentialVending` 身份认证，不建立自己的 catalog 会话，也不请求 `/v1/config`。
coordinator 无法形成路由上下文时（缺少 `DataCredentialVending` 绑定、服务端下发了未声明的请求头、
超出数量或字节上限）在派发之前拒绝查询。fragment 只携带文件、
split 和 catalog 标识，不携带凭据；不能把只存在于 coordinator 内存中的
catalog 配置或 coordinator metadata secret 当作 worker 的执行材料。见
[ADR-0151](../../adr/ADR-0151-credential-renewal-is-driven-by-the-consumer.md) 与
[ADR-0175](../../adr/ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md)。

coordinator 和 worker 分别解析自己的启动快照。凭据通过所选 namespace 引用本机材料，发布新材料后
重启受影响的角色。fragment 继续携带准确的 catalog 版本与执行输入。

## 配置 coordinator

coordinator 通过主 HTTP 接收 worker 公告，并提供探针和管理读取。
coordinator 重启后，存活的 worker 重新宣告，coordinator 通过精确心跳与清单验证恢复放置资格。

`coordinator/config.properties` 包含 coordinator 的公共属性。

```properties
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8040
query.client.timeout=5m
query.max-length=1000000
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
catalog.management=static
```

### 默认资源组与语句排队

在 coordinator 的 `config.properties` 设置以下两个可选项。示例使用默认值。

```properties
query.max-concurrent-queries=1000
query.max-queued-queries=5000
```

两项均接受 1 到 2147483647 的整数。一个 coordinator 的客户端语句共用 `global` 组。
首次 GET 前不占运行或排队名额。解析和确定原期限后按先到先服务排队，获准后才查表。
队满报告 `QUERY_QUEUE_FULL`（131074）。原语句期限包含等待时间，超时报
`EXCEEDED_TIME_LIMIT`（131075）。当前不支持文件资源组管理器，不要部署 `resource-groups.properties`。

尚有未发布行时，停读会阻止继续拉取。HEAD 和同页重放可以维持联系。
最后一行发布且根结束与业务结论都已确定时归还名额。客户端继续取到终页，核对最终状态、
统计和会话效果。大于分页目标的合法单行可以独占一页，物理内存和格式限制仍然生效。
命令与读写共享队列。SQL `CALL system.runtime.kill_query(...)` 也可能遇到满队。
沿原 SQL 端点以有权操作该查询的身份调用 `PUT /v1/query/{id}/killed`（正文为原因）
或 `DELETE /v1/query/{id}` 可以独立申请取消。不要据此推断所有远端工作已退出或已提交的写入已撤回。

### 本地终止期限

在 coordinator 和 worker 各自的 `config.properties` 中配置。下面是默认值。

```properties
task.termination-timeout=1m
```

采用 Trino 时长语法，支持 `ns`、`us`、`ms`、`s`、`m`、`h`、`d`。最小值是 `1ms`，换算到毫秒之前就会拒绝 `0.9ms`。用 `bin/launcher run --etc-dir DIR --print-config` 和启动日志核对各角色的生效值。旧程序可能拒绝显式设置该键，回退前核对对应版本的支持矩阵。

- coordinator 在失败或取消之后限制本地等待。计时从最早胜出的原因开始，已有更早的清理截止点或排空期限就取早。例如 `novarocks.properties` 中的 `novarocks.runtime.coordinator-workload.logical-remote-cleanup-timeout-ms` 仍约束逻辑执行的远端清理，设置更长的本地期限不会续期。到点可以归还原许可，未退出的工作由原任务或回收器继续处理。
- 已成功结算的语句在残余已交接且进入本地清理后才开始计时。超期的本地 GC 不改写成功结果。正常分页、慢客户端产生的背压和单纯的远端等待不触发这项计时。
- worker 在原位置观察停止中的 Task、参与和 Root producer。到点仍未停止的工作记为已分离，排空不再等待该项。原槽和资源仍可被占用，真实退出前不会据超时生成退休或收敛回执。

`query.max-run-time` 仍决定语句的执行期限，默认 `100d`。`query.client.timeout` 仍限制客户端空闲时间。缩短本地终止期限不会让正常查询更早超时，也不会强制停止线程或撤回已交接的外部操作。出现分离时按[指标与原查询日志](metrics-migration.md#按查询定位)核对实际影响。

### 从旧配置升级

以下后缀来自 `novarocks.properties` 的 `novarocks.runtime.coordinator-workload.`
或 `novarocks.runtime.frontend-workload.`。先移除旧键。即使同时设置了新值，保留旧键也会导致启动失败。

| 旧后缀 | 操作 |
|---|---|
| `concurrency-limit` | 在 coordinator 的 `config.properties` 改用 `query.max-concurrent-queries` |
| `waiting-limit` | 改用 `query.max-queued-queries`，按真实排队语句数重新选值 |
| `capacity-wait-timeout-ms` | 删除，核对语句和物理请求的原期限 |
| `client-result-all-objects-bytes`、`internal-result-positions`、`internal-result-all-objects-bytes` | 删除，核对消费速度与实际保留数据 |
| `control-inflight-limit`、`control-ready-limit` | 删除，观察实际活动工作和控制推进 |
| `unknown-creates-limit`、`obligation-records-limit`、`scope-records-limit` | 删除，继续核对原操作与清理结果 |
| `joint-progress-turn-budget`、`retired-backing-recheck-ms` | 删除，使用实际进度和退出通知 |

最后三行的七项均无替代键。worker 在 `novarocks.runtime.` 下删除 `task-preparation-max-tasks`、
`task-preparation-max-tasks-per-participation`、`task-preparation-max-bytes`、
`internal-communication-ingress.control-running` 和 `internal-communication-ingress.control-waiting`。
保留 `task-preparation-max-workers` 和 `internal-communication-ingress.control-worker-threads`。

保留 coordinator 的 `novarocks.runtime.task-dispatch-{create,update,lifecycle}-permits`。
部署窗口沿用 Create 许可。`task-dispatch-control-permits` 默认 4，仍供宿主和报告存储使用，
不限制一次取消能推进的操作总数。`task-{query-worker,worker}-max-queued-{operations,bytes}`
管理实际普通发送队列。保留 `task-operation-*` 的组批、排队和等待参数。
`coordinator-workload.logical-*` 中的参与票据、建立、行投递和远端清理期限仍由原宿主使用。
各键的真实拼写和角色见[配置矩阵](config-support.md)。

升级前保存原版本程序和各角色整套目录，按下文[升级集群](#升级集群)切换。
回退时先停止新请求并排空原查询，再整体恢复匹配的旧程序、角色配置和对应版本监控。
核对各 worker 重新登记、清单和就绪状态，再恢复流量。避免混用两版角色或重放提交结果未知的写入。

### 查询详情与历史

客户端沿初始 SQL 响应的 `infoUri` 读取原语句详情。在 SQL listener 上携带同一身份头请求。记录存在且当前身份有权查看时返回 200，已认证但无权时返回 403，记录缺失时返回 410。`?pruned=true` 只缩减本次响应的字段。查询详情和 `system.runtime.queries` 使用同一索引。

在 coordinator 的 `config.properties` 使用 `query.max-history` 和 `query.min-expire-age`，缺省分别为 `100` 和 `15m`。后台检查超过条数的已结束语句，可先裁剪已定稿阶段的重明细，等最早的超数记录达到最小年龄后再移除。未超出条数时，记录可以超过该年龄。删除旧 sidecar 的 `novarocks.runtime.coordinator-workload.query-history.max-age-ms` 和 `max-bytes`（以及早期 `frontend-workload` 前缀的对应键）。旧年龄阈值和字节设置没有直接换算。

结算时从 FE 服务内存账户尽力保存历史。最小记录仍可查时，详情标记 `storageUnavailable`。完整记录未能保留和显式收缩移除记录分别记入 FE 计数。MEM-1 M08b 在统一的 FE 内存压力轮次中接入原申请续办和回收联动。见 [ADR-0312](../../adr/ADR-0312-observe-query-details-from-the-original-statement.md)。

`coordinator/node.properties` 使用与各 worker 相同的 `node.environment`、独立的 `node.id`，
并按 coordinator 部署选择 `node.data-dir`、`node.internal-address` 与 `node.bind-ip`。

`coordinator/novarocks.properties` 可配置内部通信的接收容量。

```properties
novarocks.runtime.internal-communication-ingress.worker-threads=8
novarocks.runtime.internal-communication-ingress.max-blocking-threads=64
novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes=67108864
novarocks.runtime.internal-communication-ingress.control-request-max-bytes=1048576
novarocks.runtime.internal-communication-ingress.control-response-max-bytes=67108864
novarocks.cluster.heartbeat-interval-ms=1000
novarocks.cluster.heartbeat-timeout-retries=3
```

coordinator 的 RPC 消息上限用于出站客户端。
将消息上限与 worker 一起部署，结合 transport 队列、worker Task 准备和结果窗口核对实际容量。

匹配的 catalog 定义和通过认证及清单验证的实际 worker 一起决定片段放置。为每个角色安装实际使用的 Iceberg 定义和本机授权，见[角色本地 catalog 部署](catalogs.md)。Iceberg 支持持久表读写。Paimon 保留 catalog 配置及投影，目录和读取能力暂停。

启动 coordinator：

```bash
NO_PROXY=127.0.0.1,localhost \
bin/launcher run --etc-dir ./coordinator
```

启动成功后会输出：

```text
NOVAROCKS_READY role=coordinator pid=<pid> http_port=8040 node_id=analytics-coordinator environment=analytics_prod process_id=<uuidv7>
```

coordinator 的 Trino 客户端入口固定绑定 `127.0.0.1`。
`query.client.timeout` 缺省五分钟，
约束同一查询两次客户端请求的间隔。 `HEAD nextUri` 也刷新间隔。单次响应有 30 秒写出期限，
超时后客户端可重试原页。 `query.max-length` 缺省 1,000,000 UTF-16 code units，
允许值为 0 至 1,000,000,000，超限返回 `QUERY_TEXT_TOO_LARGE`。

## 客户端身份与主监听

FE 在每个启用的主监听上提供 Trino SQL、管理读取、探针和 worker 公告。BE 只提供本角色的管理读取与公共信息。各角色独立安装配置。缺省 HTTP 端口 8080，HTTPS 缺省关闭，启用后端口缺省 8443。端口 0 表示由操作系统分配，READY 只列出实际绑定的 `http_port`、`https_port`。删除原来的 `novarocks.local-client.port`、`.user`、`.default-time-zone` 和对应的公开来源声明。

### 选择客户端入口

以下各行列出需在角色 `config.properties` 中设置的键。保留原有部署共享秘密和节点配置。

| 部署 | 配置 | 客户端 |
|---|---|---|
| 可信网络 HTTP 自报 | 使用缺省方法，设置 `http-server.http.port=8040` | 发送 `X-Trino-User`，可达者都能声明用户名，明文不保护查询和结果 |
| HTTPS 自报 | `http-server.http.enabled=false`、`http-server.https.enabled=true`、`http-server.https.keystore.path=/etc/novarocks/public.pem` | HTTPS 保护传输，用户名仍由客户端声明 |
| HTTPS 密码 | 在 HTTPS 自报示例上增加 `http-server.authentication.type=PASSWORD`，安装下述文件 | JDBC 连接 `jdbc:trino://sql.example:8443?SSL=true`，单独传用户名和密码 |
| 双协议混合 | 在 HTTPS 密码示例上启用 `http-server.http.enabled=true` 并设置 `http-server.authentication.allow-insecure-over-http=true` | HTTPS 要求密码，HTTP 只允许自报。须限制能访问 HTTP 的来源 |

双开时即使仅使用缺省 INSECURE，明文自报也需显式开启。禁用明文自报时，HTTP 语句请求得到 403。允许自报却缺少用户名，或凭据验证失败时返回 401。裸 `HEAD /v1/statement` 也要求身份。JDBC 的 `validateConnection=true` 只传用户名时可能因 HEAD 没有用户头而失败。自报模式下先用普通提交验证可用性。任何模式都应限制对查询的访问范围，当前默认策略允许已登录用户查看和取消其他用户的查询。

在要求密码的角色目录安装 `password-authenticator.properties`，其中引用仅该角色可读的密码文件。按行存放用户名、冒号和受支持的 bcrypt 或 PBKDF2 编码。请勿提交真实密码文件。

```properties
password-authenticator.name=file
file.password-file=/etc/novarocks/password.db
file.refresh-period=5s
```

可选的 `group-provider.properties` 如下。组文件每行形如 `analysts:alice,bob`。新提交使用刷新后的组，已登记语句保留原组。执行 `SELECT current_user, current_groups()` 可查看本次有效身份。连接器操作收到有效用户和组，REST、存储凭据由各角色自行提供。

```properties
group-provider.name=file
file.group-file=/etc/novarocks/groups.txt
file.refresh-period=5s
```

`/v1/info` 和 FE 健康探针公开。管理读按本角色的认证方法取用户。配置 `management.user` 后，HTTP 管理读优先用固定身份。HTTPS 还须 `management.user.https-enabled=true`。固定用户不授予 SQL 权限。开发诊断只在明确授权的本地测试会话中经私有 Unix socket 提供。

### 证书、公告和转发

公开 PEM 包含证书链和未加密私钥，客户端校验公开 DNS 名。启用 `internal-communication.https.required=true` 和 HTTPS 后，同部署节点可使用自动证书，worker 的 `discovery.uri` 指向可达的 FE HTTPS 名称和端口。双证书模式为公开 JDBC 分配独立 DNS 名，SNI 为该名称时选择 PEM。节点名或无 SNI 时选择自动证书。自动证书覆盖节点 IP 及对应编码名。不同用途的名称不能重叠。只使用公开 PEM 或外部代理时，给 worker 配置相应的原生信任根。公告始终要求部署 JWT。

只在可信代理和内部节点能直连主监听的网络启用 `http-server.process-forwarded=ACCEPT`。边缘先清除外部转发头，再写入实际公开协议、主机、端口和可选的 `X-Forwarded-Prefix`，并把带前缀的续页和取消转发到 FE。缺省 REJECT 遇到 `X-Forwarded-*` 返回 406，IGNORE 使用直接连接。转发不改变节点公布的 URI。双开时内部 HTTPS 必需则节点公布 HTTPS，否则公布 HTTP。

## 内部连接与文件描述符

Data 和 Control 使用各自的监听与运行时。连接绑定到准确的进程、端点、方向和通信类别。
握手和首个认证请求受原期限保护。长订阅与短观察分开拨号，同代并发拨号共享结果。
连接、流和实际响应数据各自保留到退出。部署同版角色即可获得 Root 支持，放置仍核对身份、
版本和目录清单。准备线程数、Root 存储及消息设置由实际使用方管理。

部署者按峰值并发、长期订阅、连接换代、目录和存储文件的实际使用设置进程 `RLIMIT_NOFILE`。
服务不提高或预留描述符，也不再按角色核对固定启动下限。监听遇到 `EMFILE` 或 `ENFILE` 后
等待 100 ms 再尝试接受连接，关闭可以打断等待。核对进程和系统的打开文件数以及各连接的
实际寿命，释放占用后用新连接验证恢复。已失败的发起请求仍按原期限和结果处理。

## 内部通信入口容量与观测

每个抓取目标由 `novarocks_node_info{role="coordinator"}` 或
`novarocks_node_info{role="worker"}` 提供本地角色，样本值为 1。共同的测量使用同一指标族。
可按抓取目标的 `job,instance` 关联角色并保留各端的原始样本。

```promql
novarocks_rpc_lane_streams{direction="outgoing",dimension="used"}
  * on (job, instance) group_left(role) novarocks_node_info
```

coordinator 的 `novarocks_worker_registrations` 计全部已登记 Control 地址，
`novarocks_eligible_workers` 单独报告可放置数。按 [指标迁移表](metrics-migration.md) 更新抓取、告警和仪表盘查询。

worker management HTTP 的 `/metrics` 或 `/metrics?type=json` 提供当前 RPC 准入的具名读数。
`novarocks_rpc_ingress_slots{class,phase,dimension}` 提供 ordinary 的 running/waiting 占用和上限。
control、exchange_control 和 root_result 只观察真实 running 占用。
`novarocks_rpc_response_backings` 记录仍在途的 body 和 DATA。
`novarocks_worker_node_resources{resource}` 显示实际任务、准备输入、请求与 Context 元数据。
`novarocks_rpc_ingress_oldest_wait_since_unixtime_seconds`、
`novarocks_rpc_ingress_last_progress_unixtime_seconds` 与拒绝/等待累计计数辅助
判断门是否在推进。`novarocks_rpc_async_first_poll_lag_seconds` 与
`novarocks_rpc_blocking_queue_wait_seconds` 分别观察 async 首次调度与仍由
exchange、RF、catalog、heartbeat 使用的 blocking 排队。Task 协议控制由共用控制面推进；
旧独立控制线程及其 `novarocks_backend_rpc_control_queue_wait_seconds` 指标已退役。
Worker 不再有全局任务注册表锁观察指标。
`novarocks_control_plane_pollers{worker,resource}` 从原 poller 读取阶段、
单调时间、Core/host 推进和 timer 观察；阶段 5 只表示循环退出，不证明已 join。
`novarocks_control_runtime_inputs{class,resource}` 观察各输入类别的实际步数、
工作量、panic 与时间采样；`handoff_to_step` 包含入锁前交接等待，`step_elapsed`
使用原单调时钟，不是 CPU 时间。没有时间来源时不输出时长。
`novarocks_control_runtime_ledger{resource}` 与
`novarocks_control_runtime_capacity_refusals{reason}` 分别保留账本锁竞争、
Scope 失效和按类型分类的容量事务结果；`exhausted` 仍是普通背压，不产生新的失败政策。
`novarocks_control_runtime_inventory{resource}` 直接遍历原账本，每次 scrape 最多
访问 256 条记录，只有本轮完整遍历才输出新观测区间；其起止时间、访问数与
`novarocks_control_runtime_observation_available{source}` 一起判断。
跨页结果不是同一瞬间的库存，未完成或 busy 不使用旧缓存或默认零。
库存诊断失败由 `novarocks_control_runtime_observation_errors{source,reason}`
保留准确类别，该区间不输出，其它原指标仍可采集。
Work 的 queued/started/body-exited 阶段与原 Report/owned-position 库存分别列出；
queued 不等于实际执行器排队，body 退出也不等于报告已消费或额度已归还。
`novarocks_worker_admission{resource}` 的逻辑票据数是元数据观察，
不授予容量，也不证明真实退出。
`novarocks_protocol_retention{owner,resource}` 分别观察 `context`、`ticket`、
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
`novarocks_protocol_retention_snapshot_available{owner}` 区分缺失、busy 或 poisoned
owner；不可用时省略该 owner 数值，不能用上次读数或零替代。跨 owner 采样不是原子快照，
记录与估计均不授准入容量、不触发提前淘汰，也不能作为物理退出证明。
`novarocks_task_preparation_snapshot_available` 为 1 时，本次 scrape 含有
实际准备输入、等待作业与运行线程的独立样本。Accepted 只表示已接管，
出队、Installed 或终止回执都不能证明输入已被释放。
缺失采样 owner 或独立采样锁忙时，该指标为 0 并省略该族数值；不能解释成零占用
或沿用旧读数，也不能推断整个控制面被锁住。Root ownership、execution quiescence、
control plane 与 admission 各有自己的 availability 指标和采样边界。
`novarocks_execution_quiescence{resource}` 区分原执行责任与冷 Context/Root
元数据，`novarocks_root_ownership{resource}` 观察实际通道与 holder。
跨 owner 采样不构成原子快照，任何 gauge 也不签发业务收敛或退款证明。
`novarocks_saturation_source_available` 对尚未接入此读数面的 Exchange slot
与内存账本报告 unavailable（值为零），不能把它解释成这些资源空闲。

## 内存分配归属与残留诊断

每个 worker 的 management 端口导出本进程的内存读数。Server 全局 allocator 记录不同尺寸的请求。Work 裁决使用原资金和实际交付的承诺，query 和 residual 读数是独立的物理字节采样。普通小对象可能进入进程盲区。

| 指标 | 口径与有界标签 |
|---|---|
| `novarocks_process_counted_live_bytes{band}` | small/tagged 的存活请求字节。tagged 含 8 B token，普通混合扩容含 24 B 尾部。 |
| `novarocks_process_counted_operations_total{band,kind}` | alloc/dealloc/realloc/failure 事件，跨段是一次 realloc |
| `novarocks_process_counted_requested_bytes_total{band,flow}` | 请求字节流量；含完整块跨段迁移，不是只有 process delta |
| `novarocks_memory_attributed_bytes{band,class}` | tagged/r1_small × query/residual/service 的 signed 独立事实采样 |
| `novarocks_memory_unattributed_bytes` | 无有效 owner 的 tagged 请求 |
| `novarocks_memory_ledger_blind_spot_bytes` | small 进程请求减 R1 small；普通环境小对象无查询来源 |
| `novarocks_memory_attribution_reconcile_bytes` | tagged 进程请求减全部 tagged lane（含 unattributed） |
| `novarocks_memory_lane_records{class,production}` | 四类责任 × producing/sealed/stopped 的记录数 |
| `novarocks_memory_lane_record_capacity`, `_high_water`, `novarocks_memory_lane_records_draining` | 固定记录容量、采样扫描前缀与待回收数 |
| `novarocks_memory_lane_record_segment_requested_bytes`, `novarocks_memory_observation_metadata_bytes` | segment 请求 backing 与本 authority 观测控制估计；不等于 resident，不加入 S1 的资金 C |
| `novarocks_memory_batch_threshold_bytes`, `_pinned_slots`, `_slot_balance_estimate_bytes` | Q=1 MiB、独立采样 pins 与 Q×pins，排除在途项 |
| `novarocks_memory_attribution_faults_total{kind}` | 七类固定故障计数；观测不拒绝 SQL |
| `novarocks_memory_attribution_sample_unixtime_seconds`, `_sequence_sum` | 采样时间与独立序号的 wrapping sum；不是一致快照或结清收据 |

`band`、`class`、`production`、`kind`、`flow` 均为固定枚举，不增加 query/account/origin 标签。纯 small 路径不读 TLS，≥512 B 请求的尾部保存下标/代次；free 按原来源扣回。R1 allocator-api 零尺寸没有物理事实，tagged 与 R1 small 对同一块只发布一份。

作用域完成后每槽余额 <Q，但在途分配无先验上界，Q×sampled pins 不能证明瞬时物理峰值或已结清。signed 盲区/对账可以暂时为负，不能 clamp 为零；孤立的对账非零也不能判为缺陷。停止 lane 生产仍保留执行中 Query；真正 Work teardown 才转 Residual。U=ΣC_query 不包含来源诊断，root C/N 不因重分类下降，真实释放和闲置授权归还另计。RSS/cgroup/jemalloc 读数保持独立，不能和请求/责任事实相加。

以下 Prometheus 规则是故障提示示例，阈值与路由由部署 owner 决定；先按 instance 看原值、采样进展和退出证据。残留增长只记诊断，不能据此自动 kill 已退出查询。

```yaml
groups:
  - name: novarocks-memory-attribution
    rules:
      - alert: NovaRocksResidualMemoryGrowth
        expr: increase(novarocks_memory_attribution_faults_total{kind="residual_growth"}[5m]) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Residual allocation growth on {{ $labels.instance }}"
      - alert: NovaRocksAttributionCoverageFailure
        expr: increase(novarocks_memory_attribution_faults_total{kind=~"binding_failure|record_exhaustion|generation_exhaustion|scope_refusal"}[5m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "Allocation attribution coverage degraded on {{ $labels.instance }}"
      - alert: NovaRocksAttributionLifetimeFault
        expr: increase(novarocks_memory_attribution_faults_total{kind=~"orphan|reclaim_nonzero"}[5m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "Allocation attribution lifetime fault on {{ $labels.instance }}"
```

unsafe 的地址、别名和生命周期要求继续由模型/Miri 与静态复核承担；指标可读、分布式场景通过或 smoke 不代替它们。当前阶段仅维护功能与数据正确性，旧内存测量入口已退出，不作 Linux 性能达标结论。详见 [memory 核心边界](../development/memory-boundary.md) 与 [memory tests](../../../novarocks/resource/memory/tests/README.md)。

## 内部通信认证与传输选择

同一部署的 coordinator 与 worker 配置相同的 `node.environment` 和
`internal-communication.shared-secret`。使用密码学随机数生成至少 32 字节随机材料，
通过本机凭据引用供每个角色启动时解析。

`novarocks.internal-communication.transport` 缺省为 `h2c`，通过部署 JWT 认证。需要 TLS 1.3 时
整组使用 `automatic` 或 `pem`。RPC 证书、精确 IP/DNS reference 与轮换要求见
[RPC trust、JWT 与可选 TLS](internal-communication.md)。

## 升级集群

- 整组重启。先停用当前部署的新查询入口并等待已有查询完成，再停止 coordinator 和 worker。用同一新版本启动所有角色，等待 coordinator 的 `/cluster-readyz` 返回 200，并核对预期 worker 都已可调度，然后恢复客户端路由。
- 外部蓝绿。新旧部署各用独立发现端点和部署共享秘密。先等待新集群 `/cluster-readyz` 返回 200 并核对预期 worker，再在负载均衡器或 Trino Gateway 激活新集群，确认已健康且可路由。随后停用旧集群的新查询路由，让已提交查询的后续请求按 query id 回到原 coordinator。确认原部署排队与运行查询归零后关停。详见[蓝绿排空](disposable-frontend.md#probes-与蓝绿-drain)。

## 验证集群

在 coordinator 主机上使用 Trino CLI 连接，SQL 仍采用 NovaRocks 当前方言：

```bash
trino --server http://127.0.0.1:8040 --user root --execute 'SELECT 1'
```

`--catalog lake --schema sales` 可把 catalog/schema 名称带入每条语句；服务端只在实际使用名称时解析存在性。
CLI 按响应头应用 `USE` / `SET` 产生的会话变化。客户端必须沿 `nextUri` 消费至结束页：最后一个数据页仍带 `nextUri`，
下一次请求才确认它；重试同一 token 得到相同响应，`DELETE nextUri` 请求取消查询。

HTTP 入口观察可使用以下两项；它们不证明 worker 已经获得调度资格：

```bash
curl --noproxy '*' -fsS http://127.0.0.1:8040/v1/info
curl --noproxy '*' -fsSI -H 'X-Trino-User: root' http://127.0.0.1:8040/v1/statement
```

采用 Trino 客户端协议不扩展 SQL 方言、时间语义、元数据查询、预编译语句或多语句事务。
Trino 呈现对宽整数、无符号整数、opaque 与精度大于 38 的 decimal 在规划期具名拒绝；DDL 与会话语句提供 `updateType`，
没有真实逻辑写计数时不填 `updateCount`。

检查集群就绪与 worker 成员。版本不符时，查看管理行中的 `version_status`、`node_version` 和 coordinator 告警。

```bash
curl --noproxy '*' -fsS "http://<coordinator-host>:8040/cluster-readyz"
curl --noproxy '*' -fsS -H 'X-Trino-User: operator' "http://<coordinator-host>:8040/novarocks/v1/workers"
```

管理请求访问 coordinator 的主 HTTP 监听。排查某台 worker 时按以下顺序核对。

1. 用相同实例路径执行 `bin/launcher status --etc-dir DIR`，记录活动 PID。
2. 找到该 PID 对应的 `NOVAROCKS_READY`，取安装 `node_id`、本次 `process_id`、本机监听端口及公布的 `control_endpoint`。NAT 场景下公布的 Control 端口可以与本机端口不同。
3. 用 `control_endpoint` 在 `GET /novarocks/v1/workers` 的 schema 4 `workers[]` 中定位行，查看 `last_announce_age_ms`。登记后尚未取得描述符时，`node_id`、`process_id` 及 Data `endpoint` 均为空。
4. 核对该行的 `node_id`、`process_id` 与 READY 一致，且 `identity_verified=true`。按安装名查询 `system.runtime.nodes`，它展示已观察到且版本匹配的 worker，失去资格后仍可显示为 `inactive`。同名安装分别产行；管理响应的 `conflicts` 列出当前进程及已知的 HTTP、Control RPC 和 Data RPC 地址。
5. 核对 `eligible=true` 表示可参与新查询的放置。通过 `GET /novarocks/v1/cluster` 的 schema 7 `cluster.eligible_worker_count` 查看汇总。同一资源的顶层 `coordinator` 对象提供该 coordinator 的安装名和本次进程 UUID，零个合格 worker 时也可读取。

无登记行时，先查看 worker 日志里的公告入口和失败原因。coordinator 的 `novarocks_worker_announce_total{outcome}` 只统计进入登记处理的公告，网络发送失败与登记前的认证拒绝均未进入该计数。

```sql
SELECT node_id, http_uri, node_version, coordinator, state
FROM system.runtime.nodes
WHERE node_id = 'worker-west';
```

执行最小查询：

```sql
SELECT 1;
```

使用 `USE lake.sales` 选择有效的 catalog 和 schema。如果后续 `USE lake.missing` 返回 `NOT_FOUND`，会话仍可沿用原选择。执行 `SELECT current_catalog, current_schema` 可核对当前会话。普通表查询按对象层级返回 `CATALOG_NOT_FOUND`、`SCHEMA_NOT_FOUND` 或 `TABLE_NOT_FOUND`。

如果集群连接了 external Iceberg catalog，再执行一条真实表查询，确认 coordinator 调度、worker 执行和外部存储访问均可用。配置了 Paimon catalog 时，确认 catalog 投影保留、目录及读取操作返回 `Unsupported`。Paimon 的恢复条件与恢复后的外部 GC/expiration 保留前提见 [Paimon Connector（读取暂停）](../connectors/paimon.md)。

## 发现与管理 worker

worker 以 `config.properties` 的 `discovery.uri` 指定一个或多个逗号分隔的 HTTP(S) 入口。每次启动生成新的 UUIDv7，向每个入口公告 Control 地址。coordinator 每次拉取核对地址、部署、完整发布版本、状态及能力，并按准确进程和清单承诺核实 catalog。

使用反向代理时，将 worker 的 `discovery.uri` 指向含前缀的公开入口。

```properties
discovery.uri=https://coordinator-gateway.example/analytics
```

代理将 `/analytics/novarocks/v1/announce` 转发到 coordinator 主 HTTP 的 `/novarocks/v1/announce`，保留请求方法、`text/plain` 正文和 `X-NovaRocks-Internal-Bearer`。代理附加 `X-Forwarded-*` 时，在 coordinator 的 `config.properties` 根据部署选择 `http-server.process-forwarded=IGNORE` 或上述受信的 ACCEPT。私有代理 CA 可通过 worker 进程的 `SSL_CERT_FILE` 或 `SSL_CERT_DIR` 配置，具体校验规则见 [内部通信](internal-communication.md#worker-公告入口和-https-信任)。

中断公告满 30 秒后，既有 worker RPC 即使仍健康也会失去新放置资格。确保代理随 coordinator 同步启动和恢复。多入口均可登记，部署者负责将 SQL 调度流量交给唯一的 active coordinator。

升级时用目标版本的 `--print-config` 检查每份目录。将旧 `novarocks.internal-communication.frontend-endpoint` 迁到 worker 的 `discovery.uri`，删除旧 `novarocks.cluster.backend-announce-*` 键和 coordinator 的 RPC 监听键。成组替换所有角色二进制、目录、fixture 与管理读取器。

### 单次执行与重提

升级前检查每份 `novarocks.properties` 及其生成模板。从 `novarocks.runtime.coordinator-workload.` 和旧的 `novarocks.runtime.frontend-workload.` 两套前缀下删除以下四个后缀。保留其中任一键都会导致启动失败，设为零也会失败。

- `restarts-per-work`
- `old-attempts-per-work`
- `old-attempts-limit`
- `logical-replacement-reservation-ms`

读取 `/novarocks/v1/cluster` 时核对 schema 7。`workload.governance.admitted_queries`
是已授予许可的语句数，`queued_queries` 和 `peak_queued_queries` 是真实排队数及峰值。
删除对 `old_attempts`、`unknown_creates`、`control_ready`、`control_inflight`、
`waiting_records`、`waiting_bytes` 及其旧峰值的依赖。分别观察 `obligations`、
`obligations_settled_with_evidence` 与 `obligations_tracking_ended_remote_unknown`。
`result_bytes` 和 `peak_result_bytes` 依次记录缓冲、快照、内部数据、重放和响应。
也可读取 `novarocks_coordinator_result_bytes{kind,stat}`。重放和响应可能引用同一载荷。
按原查询 ID 查 `infoUri` 的 `resourceGroupId`、`queryStats.queuedTime` 及 `nova` 的
`resourceGroupWaitMillis`、`grantedAt`、`releasedAt`、`releaseReason` 和结果字节。
前者包含领取前的等待，资源组等待只含实际排队。

每段分布式计算最多启动一次。执行中的 worker 退出导致计算失败时，即使尚未返回首行，原请求也会收到错误。同一页重取和同一操作的协议重放仍然有效。可用节点恢复放置资格后，可以另行提交读请求。新请求可能读取不同快照。

容量不足、进程资源限制或 Connector 暂时不可用都可能使 MV 刷新失败。显式提交新的 `REFRESH` 时，系统按原 Pending 记录核验目标、绑定、源窗口和预算。多步命令可能已经产生外部效果。写入提交结果未知时，先核对实际发布结果，禁止盲目重提。详见 [ADR-0329](../../adr/ADR-0329-start-each-logical-execution-at-most-once.md)。

## 启停顺序

推荐启动顺序：

1. 启动对象存储、catalog、HDFS 等外部依赖。
2. 启动 coordinator 节点，等待 `NOVAROCKS_READY role=coordinator ...`。
3. 启动所有 worker 节点，等待 `NOVAROCKS_READY role=worker` 及管理 API 中 `eligible=true`。
4. 访问 coordinator 管理 API `GET /novarocks/v1/workers`，核对全部预期 worker。
5. 执行最小查询和一条真实数据查询。

推荐停止顺序：

1. 在 LB/Gateway 中 external deactivate 旧 coordinator，先停止把新连接路由到它。
2. 用 coordinator 实例的 `bin/launcher stop --etc-dir DIR` 发送 SIGTERM 并等待退出。排空期间 `/livez` 仍为 200，`/readyz` 变为 503。Trino 拒绝新 `POST`，尚未执行的登记在首次 `GET` 时得到 `SERVER_SHUTTING_DOWN`。执行中的查询可继续取页、取消和心跳。写入期限到达时，仍在等待结果的 SQL `GET` 可在最终关闭前立即写出排空决定。写入阻塞即断开，响应后不再复用该连接。
3. coordinator 退出后再停止 worker。为每个角色分别预留排空和最终清理的总时间，另加编排器余量。下表适用于正常停机。

| 角色 | 排空窗口 | 最终清理窗口 |
| --- | --- | --- |
| coordinator | 关闭新准入，默认最多 300 秒。提前排空就提前开始最终清理。对剩余语句的额外取消等待不超过本地期限与排空余量中的较小值 | 从排空结束起默认 30 秒。并发处理 HTTP 条目、关闭监听、产品服务和 Host 多轮清理共用同一截止点 |
| worker | 关闭新参与并中止未关闭参与，最多等待本角色的 `task.termination-timeout`，默认 1 分钟。只等尚未分离的本地活动，不等纯协议保留项 | 30 秒。RPC 监听关闭与入口确认、回放清退、节点及扫描 I/O 关闭共用同一截止点 |

coordinator 在 `novarocks.properties` 中分别使用 `novarocks.server.coordinator-drain-timeout-ms` 和 `novarocks.server.coordinator-cleanup-timeout-ms`。编排器的 `terminationGracePeriodSeconds: 360` 示例见[可丢弃 FE 部署](disposable-frontend.md)。worker 默认两段合计最多 90 秒，修改本地期限后应相应调整编排器预算。

最终清理由独立的进程监督线程限时，运行时关闭不会再获得一整段时间。到点仍未完成时，监督线程向标准错误输出 `NOVAROCKS_ROLE_FINAL_TIMEOUT` 和 `status` 并退出。此时退出码仍反映原停止原因，不能据正常退出码断定每个执行体都已返回。在关闭监听前保存各目标的分离指标和日志。

## 常见问题

| 现象 | 处理方式 |
| --- | --- |
| 管理 API 的 `workers[]`为空 | 确认 worker 已启动、`discovery.uri` 可达 coordinator 主 HTTP 公告路由，且所有角色的内部通信配置一致。 |
| worker 一直不 Eligible | 确认 coordinator 能访问 worker 的两个 advertised endpoint，特别是 Heartbeat 的 Control 端口；核对登记控制地址、最近心跳及 catalog、进程与发布版本诊断。 |
| `Unauthenticated` 或内部通信配置导致启动失败 | 核对每个 coordinator/worker 的 `node.environment`、解析后的共享秘密与传输模式。 |
| TLS handshake / certificate failure | 所有 role 必须使用同一 TLS mode；检查 advertised IP/DNS reference 与 certificate SAN，PEM mode 还要检查显式 trust roots。 |
| Trino 返回 HTTP 403/401 | 核对有效协议、自报开关、CLI 用户名与选定的认证方式。 |
| Trino 返回 `ABANDONED_QUERY` | 客户端超过 `query.client.timeout` 没有拉取或心跳；这与查询执行超时不同。 |
| 查询报 `NO_NODES_AVAILABLE` | 当前 coordinator 没有可调度的 live worker；先恢复或注册 worker。 |
| coordinator 启动时拒绝 catalog | 运行 `bin/launcher run --etc-dir DIR --print-config --format json` 核对角色中的 catalog 文件和引用。动态模式需要开发构建和 coordinator 的 `catalog.store=memory`。 |
| worker 启动时配置校验失败 | 核对 `discovery.uri`、角色专用键及两条 RPC 监听的非零独立端口。 |
| RPC 或 management endpoint 冲突 | 让 coordinator 主监听、worker Data gRPC、worker Control gRPC、worker management HTTP 使用不重叠的 bind endpoint；同时检查 wildcard bind。 |
| 接受连接时出现 `EMFILE` 或 `ENFILE` | 分别检查进程和系统的打开文件数，区分长流、换代重叠和泄漏。释放描述符后验证新连接。 |
| `/metrics` 在 gRPC port 不可用 | 改访问对应 role 的 `http-server.http.port`；metrics 使用 role-local registry，不会跨 coordinator/worker 混合。 |

### Worker 内存配置迁移

Worker 用进程内存上界 P 解释 `memory.heap-headroom-per-node` 与
`query.max-memory-per-node` 的百分比。两项默认各为 P 的 30%，节点池默认容量为
P 的 70%。两项也支持固定字节数。配置文件缓存后，节点池容量为 P 减去 headroom 和缓存预算。单查询上限须为正且不能超过节点池容量。
coordinator 保留进程内存观测，并以条数和最小寿命约束查询历史。节点查询限制由 Worker 执行。

在升级前移除 `novarocks.runtime.memory.capacity-bytes` 与
`novarocks.runtime.memory.control-bytes`。旧版本的四分之一治理容量默认值改为 P 的 30%。
内存监控改用池容量、已计、残留和 Query 汇总指标，旧 Work 与结清指标的对照见
[指标迁移](metrics-migration.md#worker-池指标迁移)。会话属性 `query_max_memory_per_node` 可降低本条语句在每个 Worker 上的上限。
同一节点内，属于同一 QueryId 的 Task 共用这个上限。越限返回
`EXCEEDED_LOCAL_MEMORY_LIMIT`，客户端可从错误的 `Top Consumers` 和查询详情中核对 stage。
见 [ADR-0318](../../adr/ADR-0318-account-worker-memory-by-trino-query-hierarchy.md)。

### Worker 压力与进程保护

FE、BE 按配对版本整体切换。上面的池容量是布局预算 B。
`novarocks_memory_layout_bytes{component="pool"}` 报 B，
`novarocks_memory_pool_capacity_bytes` 报有效容量 E。每份 Worker 报告按本份的已计与 E 判满。
E 可降至零。池满时仍在增长且已用完小额保证的 Task 可以停放，已接数据和收尾仍能推进。
原查询上限不随 E 改写。

Worker 每 100 ms 检查一次。jemalloc 活跃页扣除估算查询实占和预算内缓存标记量后，
超出 headroom 的部分等量缩池。相邻两次都恢复才扩池。驻留量达到 P 的 90% 时先回收，
回收成功后新驻留量仍达到 P 时可中止本机估算实占最大的合格查询。连续提交至少相隔 500 ms。
`EXCEEDED_LOCAL_MEMORY_LIMIT`（131079）也可能来自进程保护，查看
`Worker process reached its memory limit`、进程上界与回收后驻留量。
进程保护与 FE 仲裁可能分别选中不同查询。等待、发起、首因获准和真实释放分开计数。

Linux 默认构建让同一 jemalloc 接管可绑定的普通 C 分配。升级前分别保存 FE、BE 的
`_RJEM_MALLOC_CONF` 和 `MALLOC_CONF` 原值与未设置状态，检查服务管理器、容器及启动脚本是否已设置后者。
先处理冲突，将原前缀键中需要保留的配置迁移到 `MALLOC_CONF`，逐角色重启并核对
`process allocator configured` 日志里的实际衰减参数、后台线程及统计。回退时恢复两端原程序和两键原状，
重新核对日志。macOS 仍用 `_RJEM_MALLOC_CONF`。System 诊断构建不提供 jemalloc 校正、回收或进程保护。

绑定到同一堆的 C 分配进入进程统计，未必有 Rust 查询归属。RSS、cgroup 匿名页另作诊断。
独立堆、直接映射和采样间突增仍可能引起系统 OOM。参见 [ADR-0344](../../adr/ADR-0344-park-growing-tasks-and-protect-the-worker-process.md)。

### 集群查询内存

只在 coordinator 的 `config.properties` 配置以下属性。Worker 保留原有节点上限和头部预留。

| 属性 | 默认值 | 行为 |
| --- | --- | --- |
| `query.max-memory` | `20GB` | 整个逻辑查询的用户内存上限 |
| `query.max-total-memory` | 用户上限的两倍，默认 `40GB` | 部署值不能低于用户上限，目前没有可撤销内存 |
| `query.low-memory-killer.policy` | `total-reservation-on-blocked-nodes` | 默认按满池节点合计，`total-reservation` 按所有可用节点合计。忽略大小写，拒绝 `none` |

两项上限使用绝对 DataSize。隐藏会话属性 `query_max_memory` 与 `query_max_total_memory` 可以独立降低限制。每项按语句取部署值与会话值中的较小者，RESET 恢复部署基线。越限返回 `EXCEEDED_GLOBAL_MEMORY_LIMIT`（131073），先检查用户上限。新越限请求获准的这一轮跳过压力选择。新报告的满池有可终止的正占用时，协调者才按策略选一个查询，压力失败为 `CLUSTER_OUT_OF_MEMORY`（131076）。

协调者每秒汇总当前活跃及排空中 Worker 的完整池报告，单次 Control 读取从建连到最终状态共用 10 秒。双方的 `novarocks.properties` 使用 `novarocks.runtime.internal-communication-ingress.control-response-max-bytes`，默认 64 MiB。2048 B 仍然合法，但高并发时完整报告可能超出双方上限中的较小值。按峰值并发实测核心报告编码长度，检查两端限制和 `novarocks_cluster_memory_missing_members`。超限会记录实际和允许字节数。进程保护诊断只在本机保留，完整报告超限时整份缺测。

持续缺测会低估全局占用。最近失败的节点不参与越限和排名，最后成功读数仍可用于等待上一压力目标释放。业务压力失败后仍有正占用，超过 60 秒记疑似泄漏。该诊断不会退款，也不会自行触发下一次终止。详见 [ADR-0341](../../adr/ADR-0341-arbitrate-cluster-memory-on-the-original-query.md)。

### Worker 文件缓存迁移

在每个需要复用文件范围的 Worker 的 `novarocks.properties` 中填写非负整数字节数。下例为本节点预留 64 MiB。

```properties
novarocks.runtime.cache.page-cache-capacity=67108864
```

未配置或填 `0` 时关闭。原有正数直接按字节解释。若 P 为 10 GiB，headroom 为 3 GiB，缓存预算为 1 GiB，则节点池可用 6 GiB。单查询上限为 6 GiB 时可启动，超过 6 GiB 时拒绝。正容量还要求启动时取得独立的分配观察。重启后缓存为空。

升级前从每台 Worker 及配置模板删除下面五个旧键。表内均省略 `novarocks.runtime.cache.`。旧键即使填 `false` 或与容量并存也会被拒绝。

| 旧键 | 迁移动作 |
| --- | --- |
| `page-cache-enable`、`parquet-page-cache-enable` | 如果以前已有正容量但依靠任一开关关闭，请同时移除容量或设为 `0`。保留正容量会启用缓存。 |
| `page-cache-evict-probability` | 删除。按条目的实际字节权重进行 LRU 逐出。 |
| `parquet-meta-cache-enable`、`parquet-meta-cache-ttl-seconds` | 删除。Parquet 检查结果仅在扫描内复用。 |

仅设置 SQL 属性的部署若要继续缓存，先按上述方式为 Worker 配置正容量。两项会话权限默认开启，只能在已有读取路径允许的范围内生效。下面的设置保留缓存命中并禁止填充新条目。

```sql
SET SESSION novarocks_enable_populate_datacache = false;
```

同时设置 `novarocks_enable_scan_datacache = false` 可绕过已有条目。用 `RESET SESSION` 分别恢复默认权限。回退时同步恢复匹配版本的配置。参见 [ADR-0336](../../adr/ADR-0336-worker-file-cache-budget-and-ownership.md) 和[文件缓存指标](metrics-migration.md#worker-文件缓存指标)。

### Root 保留与大快照

coordinator 按需投影并保留快照批次，记录实际在用字节和峰值。列举大量名称时同时检查
计划、报文长度和实际内存。客户端分页只能减慢后续拉取，无法缩小已构造的快照。

worker 的 `novarocks.runtime.result-retained-bytes-per-root` 默认仍为 16 MiB（16777216 字节），
`novarocks.runtime.result-retained-bytes-per-process` 默认仍为 4 GiB（4294967296 字节）。每 Root 预算必须非零且
不大于进程预算；原 `WorkerResultRetainedLimits`、实际授予、计费与背压继续生效。整 Root 同时
保管 Arrow 输入、hydrate、scratch、元数据和输出段，不能与一份 wire payload 的长度上限比较。
该错误启动比较已删除，实际报文长度及其余 Root renderer / typed IPC 政策保持各自边界。

大名称列举和取消演练为各 worker 显式设置每 Root 256 MiB、每进程 4 GiB。
这些输入用于核对 257 个名称共 16777217 字节的完整结果、取消与实际退出。
部署时根据实际持有量和可用内存配置，不把这组测试输入作为放置门槛。
