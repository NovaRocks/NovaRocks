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

# 角色配置详解

[部署教程](../deployment/README.md) · [配置说明](README.md) · [集群运维](../administration/README.md)

分布式部署将 NovaRocks 的协调节点和计算节点拆分为不同进程。coordinator 角色提供 Trino HTTP 客户端入口、SQL 解析、优化和 fragment 调度；worker 角色通过独立的 Data 与 Control gRPC listener 执行 fragment 和处理控制请求。

该模式不依赖 StarRocks coordinator。当前 Server 的封闭 connector manifest 保留 Iceberg 与 Paimon；Iceberg 保留现有读写能力。Paimon 保留注册、catalog 配置与投影，目录和读取操作返回 `Unsupported`，不进入 pure catalogue。恢复须等待 paimon-rust 及其依赖支持 Arrow 60 与 zstd 0.14，并重新满足 ADR-0138 的授权读取边界，见 [ADR-0204](../../../../adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md)。StarRocks 源码仅供参考，Server 未注册该连接器。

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

两个角色分别从自己的 `novarocks.properties` 读取
`novarocks.runtime.coordination-runtime-worker-threads`。省略或填 `0` 时，按本进程可用的
CPU 并行度设置线程数，系统无法报告并行度时使用 1 个线程。填正整数可指定该角色的线程数。
coordinator 用这个运行时管理成员、心跳、清单读取和控制连接，协调每段分布式执行并监督查询回收。
worker 用它发送公告、管理节点执行的创建与排空，并为每份节点执行处理请求和作业回报。
两端的线程数可以不同。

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

[安装和启动教程](../deployment/README.md)提供 release 构建、打包和解包命令，以及本机验证用的 dev 构建。下面按配置主题组织，命令在安装根下执行。实际部署时先预检所有角色，再按[启停顺序](../administration/lifecycle.md#启停顺序)启动 FE 和各个 BE。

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

Worker 的 `config.properties` 可设置 `task.max-local-exchange-buffer-size=128MB`，默认每个本地交换或独立汇聚队列使用 `128MB` 的字节水位。生产者数量和分区数量都不放大水位。

RPC ingress 的 worker 容量按 listener 生效。worker 的 `config.properties` 中，
`exchange.max-buffer-size` 设置每个接收实例的线路字节窗口，`sink.max-buffer-size` 设置每个输出缓冲
的发送留存软阈值，两项默认均为 `32MB`。空窗口可为首个完整 Unit 授信，即使该 Unit 大于配置窗口。
有序归并需要每个活跃来源的下一行才能比较。缺少队首的来源可各获一个完整 Unit 的信用，
即使合计超过共享窗口。后续预取共用剩余窗口，所有实际分配仍受查询内存限制。
发送留存达到阈值时，生产者等留存释放后再开始下一次编码。Exchange 数据消息受接收端的 [消息上限](query-keys.md#exchangehttp-clientmax-response-content-length) 约束。
Control 监听使用独立的 Tokio 运行时。`novarocks.runtime.internal-communication-ingress.control-worker-threads`
只设置 Control 监听线程数。协调和 Task 准备各有独立的线程配置。
数据面提交的阻塞工作由 max-blocking-threads 限制，异步请求不占用该线程额度。

RPC endpoint 由唯一的 RPC method manifest 决定，认证后在读取 request body 和调用
handler 前拒绝错误域，不转发到另一条 listener：

| worker endpoint | 接受的方法 |
| --- | --- |
| Data | `ApplyTaskOperations`、`SubscribeTaskStatus`、`FetchRootResult`、`FetchTaskDynamicFilters`、`GetFinalTaskInfo`、`GetTaskInfo`、`GetFinalNodeExecutionInfo`、`PruneCatalogs`、`DeliverExchangeUnit`、`RegisterExchangeDemand`、`SubscribeExchangeGrants`、`TransmitRuntimeFilterEnvelope` |
| Control | `ApplyTaskControlOperations`、`Heartbeat`、`FetchCatalogManifestPage`、`GetMemoryInfo`、`GetNodeStatus` |

`TaskStatus.split_progress` 从 Installed 所在版本起报告全部已绑定扫描节点。每个节点分别给出接收和出队水位、在队项数、描述留存字节、窗口与关闭状态。关闭时丢弃的项不计出队。FE 按已报告取走的位置决定还能给这个节点分多少，每个扫描最多预排 256 个标准权重或 64 MiB，放不下的 Split 留在 FE。重连读取更新的完整版本。操作 ACK 只结算原投递。48 MiB 组批目标和队列软窗口都不决定单项能否传输，完整请求仍须满足两端有效的方法上限。详见 [ADR-0347](../../../../adr/ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md) 和 [ADR-0390](../../../../adr/ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md)。

同一 Data 连接上，`DeliverExchangeUnit` 使用普通入口资源，`RegisterExchangeDemand` 与
`SubscribeExchangeGrants` 的建立使用 Exchange 控制入口资源。空流的 End 通过
`RegisterExchangeDemand` 发送。需求登记和授信使用控制侧阻塞线程，响应流随实际连接寿命计量。

worker 在 coordinator 主 HTTP 公告 Control 地址。coordinator 每个已准入 attempt 冻结完整 worker descriptor，再按具体 RPC method
选择其中的 Data 或 Control endpoint，不重新查询 membership，也不在 Control 缺失时拨 Data。
消息尺寸检查在构造 protobuf 对象之前执行。数据作业已满时，`DeliverExchangeUnit`、
`TransmitRuntimeFilterEnvelope` 和 `PruneCatalogs` 可在派发前向发端明确回忙。
Task 创建和更新按原期限等待处理。worker 进入排空后，新到的创建头得到 `Gone`。
控制与 Root 请求各自使用原方法期限和报文限制。
四个 `*_request_max_bytes` / `*_response_max_bytes` 按具体 RPC 方法生效；示例中的 64 MiB 是默认值，
不是配置天花板。coordinator 客户端与 worker 入口应部署相同的消息上限；提高上限时同步调整两侧，并核对原请求
排队窗口能容纳最大请求与必要控制载体。48 MiB 只作组批目标，
不能替代具体方法的有效线长限制。gRPC 的 32 位长度表示范围与 checked arithmetic 仍保留。

接收、解码及原件交接由各自实际持有者负责。各类响应的在途引用独立跟踪，
不能用帧大小与并发上限的乘积估计进程内存上界。

按[部署教程](../deployment/README.md)先启动 FE，再启动 BE。以下是 worker 的就绪输出示例。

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
[ADR-0151](../../../../adr/ADR-0151-credential-renewal-is-driven-by-the-consumer.md) 与
[ADR-0175](../../../../adr/ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md)。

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

### 验证角色配置

用 [launcher 预检](../administration/launcher.md#安装和启动)确认每个角色。启动 FE 后在日志中核对实际入口，再启动 BE。以下为 FE 的输出示例。

```text
NOVAROCKS_READY role=coordinator pid=<pid> http_port=8040 node_id=analytics-coordinator environment=analytics_prod process_id=<uuidv7>
```

在 coordinator 的 `config.properties` 中用 `query.max-concurrent-queries` 和
`query.max-queued-queries` 分别设置默认组的并发与排队上限。按请求来源等条件分流时，改用
[文件资源组](../administration/resources.md#启用文件资源组)。worker 的 `novarocks.properties`
使用 [`novarocks.runtime.task-preparation-max-workers`](runtime-keys.md#novarocksruntimetask-preparation-max-workers)
设置进程内并行准备 Task 的线程数。同一查询的多个 Task 可以同时准备。
[`novarocks.runtime.internal-communication-ingress.control-worker-threads`](runtime-keys.md#novarocksruntimeinternal-communication-ingresscontrol-worker-threads)
单独设置 Control 监听线程数。
未声明的 NovaRocks 角色属性按未知键报告。按来源文件和行号核对
[配置支持矩阵](config-support.md)，也可用部署版本的 `--config-support` 查看声明。
Trino 属性按外部版本、别名及支持分类诊断，见 [ADR-0346](../../../../adr/ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md)。

## 内部通信认证与传输选择

同一部署的 coordinator 与 worker 配置相同的 `node.environment` 和
`internal-communication.shared-secret`。使用密码学随机数生成至少 32 字节随机材料，
通过本机凭据引用供每个角色启动时解析。

`novarocks.internal-communication.transport` 缺省为 `h2c`，通过部署 JWT 认证。需要 TLS 1.3 时
整组使用 `automatic` 或 `pem`。RPC 证书、精确 IP/DNS reference 与轮换要求见
[RPC trust、JWT 与可选 TLS](../security/internal-communication.md)。
