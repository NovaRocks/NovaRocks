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

# 运行时、扫描和任务配置

[按完整键名查找](keys.md) · [配置预检](roles.md) · [配置总览](README.md)

以下选项按角色写入 `novarocks.properties`。示例采用各角色的运行时默认值，两个过滤等待覆盖示例仅表示写法。先用同一二进制逐个预检，再重启对应进程。通过预检表示输入得到接受，仍需核对启动结果、对端兼容性和任务的实际资源使用。没有单位后缀的数值按各节标出的计量单位填写。

## 目录绑定、同步和维护

BE 负责将任务所需的目录定义与本地文件绑定，FE 负责协调目录可用性。先看同一目录在哪些节点具备执行资格，再按查询 ID 排查绑定失败、等待和重试。更改退避间隔不会修复配置不一致。

### `novarocks.runtime.catalog-bind-failed-retention-ms`

<!-- doc:config novarocks.properties -->

BE 保留失败绑定记录的时间，便于复用诊断。过短会让重复失败更频繁地触发处理。

`novarocks.properties` · BE · 正整数毫秒 · 运行时默认值为 `60000`。示例为 `novarocks.runtime.catalog-bind-failed-retention-ms=60000`。

### `novarocks.runtime.catalog-bind-max-failed`

<!-- doc:config novarocks.properties -->

保留的失败绑定记录数量上限。检查多目录重复失败时的记录淘汰。

`novarocks.properties` · BE · 正整数 · 运行时默认值为 `64`。示例为 `novarocks.runtime.catalog-bind-max-failed=64`。

### `novarocks.runtime.catalog-bind-provider-max-concurrent`

<!-- doc:config novarocks.properties -->

限制 BE 同时进行的提供方绑定，增大前观察目录服务压力与本地等待。

`novarocks.properties` · BE · 正整数 · 运行时默认值为 `4`。示例为 `novarocks.runtime.catalog-bind-provider-max-concurrent=4`。

### `novarocks.runtime.catalog-bind-provider-min-interval-ms`

<!-- doc:config novarocks.properties -->

同一提供方启动相邻绑定的最小间隔，0 不增加该间隔。与失败重试冷却分开观察。

`novarocks.properties` · BE · 非负整数毫秒 · 运行时默认值为 `0`。示例为 `novarocks.runtime.catalog-bind-provider-min-interval-ms=0`。

### `novarocks.runtime.catalog-bind-transient-retry-cooldown-ms`

<!-- doc:config novarocks.properties -->

临时绑定错误后再次尝试前的冷却。持续的凭据或权限错误要修正配置。

`novarocks.properties` · BE · 正整数毫秒 · 运行时默认值为 `1000`。示例为 `novarocks.runtime.catalog-bind-transient-retry-cooldown-ms=1000`。

### `novarocks.runtime.catalog-materialization-attempt-timeout-ms`

<!-- doc:config novarocks.properties -->

FE 一次目录实例准备尝试的时限。超时先检查对应 BE 的可达性和服务响应。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `10000`。示例为 `novarocks.runtime.catalog-materialization-attempt-timeout-ms=10000`。

### `novarocks.runtime.catalog-materialization-max-inflight`

<!-- doc:config novarocks.properties -->

FE 同时推进的目录实例准备数，限制在途工作。观察批量上线时的等待。

`novarocks.properties` · FE · 正整数 · 运行时默认值为 `64`。示例为 `novarocks.runtime.catalog-materialization-max-inflight=64`。

### `novarocks.runtime.catalog-materialization-retry-initial-backoff-ms`

<!-- doc:config novarocks.properties -->

目录实例准备失败的初始重试间隔，不能大于重试最大间隔。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `100`。示例为 `novarocks.runtime.catalog-materialization-retry-initial-backoff-ms=100`。

### `novarocks.runtime.catalog-materialization-retry-max-backoff-ms`

<!-- doc:config novarocks.properties -->

同类重试的退避上限，至少等于初始值。核对两者是否在当前故障恢复时间内有效。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `5000`。示例为 `novarocks.runtime.catalog-materialization-retry-max-backoff-ms=5000`。

### `novarocks.runtime.catalog-prune-interval-ms`

<!-- doc:config novarocks.properties -->

FE 发起目录清理检查的周期。区分目录定义清退与 Iceberg 文件回收。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `30000`。示例为 `novarocks.runtime.catalog-prune-interval-ms=30000`。

### `novarocks.runtime.catalog-prune-max-inflight`

<!-- doc:config novarocks.properties -->

FE 并发清理目录实例的上限，核对后端繁忙时的在途请求。

`novarocks.properties` · FE · 正整数 · 运行时默认值为 `16`。示例为 `novarocks.runtime.catalog-prune-max-inflight=16`。

### `novarocks.runtime.catalog-prune-rpc-timeout-ms`

<!-- doc:config novarocks.properties -->

单次目录清理 RPC 等待时限，错误后核实对端状态。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `5000`。示例为 `novarocks.runtime.catalog-prune-rpc-timeout-ms=5000`。

### `novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms`

<!-- doc:config novarocks.properties -->

FE 从湖上核对物化视图改写候选的周期。候选发现后仍要对本次查询验证，不能据此推断刷新周期。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `600000`。示例为 `novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms=600000`。

## 执行与线程资源

预检会显示声明值。自动线程数在运行时还受可见 CPU 和执行服务影响。评估各线程池时同时检查实际 CPU、排队和阻塞，不要把各处的线程数相加当成能并发运行的查询数。

### `novarocks.runtime.coordination-runtime-worker-threads`

<!-- doc:config novarocks.properties -->

控制本角色的协调线程数。FE 用这些线程维护成员、拉取心跳和清单、管理控制连接并监督查询回收。BE 用它们向发现地址发送公告。两端分别设置，可以使用不同的值。BE 的 [Control 监听线程数](#novarocksruntimeinternal-communication-ingresscontrol-worker-threads) 另行配置。

`novarocks.properties` · FE、BE · 非负整数。省略或填 `0` 时采用本进程可用的 CPU 并行度，无法取得时使用 1。预检报告显示解析后的线程数。要固定为两个线程，填写 `novarocks.runtime.coordination-runtime-worker-threads=2`。

### `novarocks.runtime.coordinator-workload.logical-rows-delivery-capacity`

<!-- doc:config novarocks.properties -->

FE 交付逻辑执行结果的通道容量。实际组装要求非零，即使 0 能通过前置解析也不能按关闭功能使用。

`novarocks.properties` · FE · 正整数 · 运行时默认值为 `32`。示例为 `novarocks.runtime.coordinator-workload.logical-rows-delivery-capacity=32`。

### `novarocks.runtime.data-runtime-max-blocking-threads`

<!-- doc:config novarocks.properties -->

全局数据运行时的阻塞线程配置。为阻塞操作预留正容量，再观察调度等待。

`novarocks.properties` · FE、BE · 非负整数，线程数 · 运行时默认值为 `64`。示例为 `novarocks.runtime.data-runtime-max-blocking-threads=64`。

### `novarocks.runtime.data-runtime-worker-threads`

<!-- doc:config novarocks.properties -->

全局数据运行时的工作线程，0 按可见 CPU 计算。检查进程 CPU 配额。

`novarocks.properties` · FE、BE · 非负整数，线程数 · 运行时默认值为 `0`。示例为 `novarocks.runtime.data-runtime-worker-threads=0`。

### `novarocks.runtime.execution-services.sink-io-max-blocking-threads`

<!-- doc:config novarocks.properties -->

写出 I/O 的阻塞线程配置。观察提交前的数据写出等待，使用正容量作为起点。

`novarocks.properties` · BE · 非负整数，线程数 · 运行时默认值为 `16`。示例为 `novarocks.runtime.execution-services.sink-io-max-blocking-threads=16`。

### `novarocks.runtime.execution-services.sink-io-worker-threads`

<!-- doc:config novarocks.properties -->

写出 I/O 工作线程配置。0 交由运行时决定。分开观察数据写出和目录提交耗时。

`novarocks.properties` · BE · 非负整数，线程数 · 运行时默认值为 `0`。示例为 `novarocks.runtime.execution-services.sink-io-worker-threads=0`。

### `novarocks.runtime.operator-buffer-chunks`

<!-- doc:config novarocks.properties -->

算子间缓冲的 Chunk 数量。增大后同时检查内存峰值和生产者阻塞。

`novarocks.properties` · BE · 非负整数 · 运行时默认值为 `8`。示例为 `novarocks.runtime.operator-buffer-chunks=8`。

### `novarocks.runtime.pipeline-exec-thread-pool-thread-num`

<!-- doc:config novarocks.properties -->

流水线执行线程数，0 按 CPU 资源确定。不是 SQL task_concurrency 的部署别名。

`novarocks.properties` · FE、BE · 非负整数，线程数 · 运行时默认值为 `0`。示例为 `novarocks.runtime.pipeline-exec-thread-pool-thread-num=0`。

### `novarocks.runtime.scan-io-max-blocking-threads`

<!-- doc:config novarocks.properties -->

扫描 I/O 运行时的阻塞线程上限。0 会拒绝，核对远端读取等待。

`novarocks.properties` · BE · 正整数，线程数 · 运行时默认值为 `16`。示例为 `novarocks.runtime.scan-io-max-blocking-threads=16`。

### `novarocks.runtime.scan-io-worker-threads`

<!-- doc:config novarocks.properties -->

扫描 I/O 工作线程数。0 使用运行时计算，和流水线计算线程各自观察。

`novarocks.properties` · BE · 非负整数，线程数 · 运行时默认值为 `0`。示例为 `novarocks.runtime.scan-io-worker-threads=0`。

### `novarocks.runtime.task-preparation-max-workers`

<!-- doc:config novarocks.properties -->

BE 准备任务的最大并发工作线程。查任务接收后至开始执行之间的等待。

`novarocks.properties` · BE · 正整数，线程数 · 运行时默认值为 `4`。示例为 `novarocks.runtime.task-preparation-max-workers=4`。

## RPC、控制与交换

下列报文限制以字节表示，长度要能装进 gRPC 的 4 字节长度字段。两端配置都要容纳实际报文。Control 的请求、响应限制各自不能超过同向普通限制。核对拒绝、占满和响应错误，见[内部通信入口容量](../administration/resources.md#内部通信入口容量与观测)。

### `novarocks.runtime.exchange-transport-timeout-ms`

<!-- doc:config novarocks.properties -->

BE 交换传输的超时，核对连接状态与接收端是否持续消费。

`novarocks.properties` · BE · 正整数毫秒 · 运行时默认值为 `30000`。示例为 `novarocks.runtime.exchange-transport-timeout-ms=30000`。

### `novarocks.runtime.internal-communication-ingress.control-request-max-bytes`

<!-- doc:config novarocks.properties -->

Control 请求最大字节数。控制调用超长时核对双方限制和请求规模。

`novarocks.properties` · FE、BE · 正整数字节 · 运行时默认值为 `1048576`。示例为 `novarocks.runtime.internal-communication-ingress.control-request-max-bytes=1048576`。

### `novarocks.runtime.internal-communication-ingress.control-response-max-bytes`

<!-- doc:config novarocks.properties -->

Control 响应最大字节数。集群内存报告过大可能导致整份缺测，检查缺失成员指标。

`novarocks.properties` · FE、BE · 正整数字节 · 运行时默认值为 `67108864`。示例为 `novarocks.runtime.internal-communication-ingress.control-response-max-bytes=67108864`。

### `novarocks.runtime.internal-communication-ingress.control-worker-threads`

<!-- doc:config novarocks.properties -->

BE 的 Control 监听和四类执行器分别使用此线程数。四类执行器分别负责节点执行物化、节点执行清理、建立清理和生命周期处理。排查公告延迟时还需核对[协调线程数](#novarocksruntimecoordination-runtime-worker-threads)。

`novarocks.properties` · BE · 正整数，线程数 · 运行时默认值为 `4`。示例为 `novarocks.runtime.internal-communication-ingress.control-worker-threads=4`。

### `novarocks.runtime.internal-communication-ingress.max-blocking-threads`

<!-- doc:config novarocks.properties -->

入口的最大阻塞线程数，不能小于 ordinary-running。将运行名额与实际线程资源配套设置。

`novarocks.properties` · FE、BE · 正整数，线程数 · 运行时默认值为 `64`。示例为 `novarocks.runtime.internal-communication-ingress.max-blocking-threads=64`。

### `novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes`

<!-- doc:config novarocks.properties -->

普通请求最大字节数。还必须大于交换传递所需的封装开销。核对任务计划包和请求大小。

`novarocks.properties` · FE、BE · 正整数字节 · 运行时默认值为 `67108864`。示例为 `novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes=67108864`。

### `novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes`

<!-- doc:config novarocks.properties -->

普通响应最大字节数。单个响应超长时核对两端与消息本身，调整总查询内存不能代替此项。

`novarocks.properties` · FE、BE · 正整数字节 · 运行时默认值为 `67108864`。示例为 `novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes=67108864`。

### `novarocks.runtime.internal-communication-ingress.ordinary-running`

<!-- doc:config novarocks.properties -->

普通入口同时运行的名额，不能超过最大阻塞线程数和本机信号量容量。

`novarocks.properties` · FE、BE · 正整数 · 运行时默认值为 `8`。示例为 `novarocks.runtime.internal-communication-ingress.ordinary-running=8`。

### `novarocks.runtime.internal-communication-ingress.ordinary-waiting`

<!-- doc:config novarocks.properties -->

普通入口可等待的名额，受本机信号量容量限制。0 不提供额外等待位。

`novarocks.properties` · FE、BE · 非负整数 · 运行时默认值为 `8`。示例为 `novarocks.runtime.internal-communication-ingress.ordinary-waiting=8`。

### `novarocks.runtime.internal-communication-ingress.worker-threads`

<!-- doc:config novarocks.properties -->

普通 RPC 入口工作线程。与 Control 入口、阻塞线程分别配置，观察普通调用吞吐。

`novarocks.properties` · FE、BE · 正整数，线程数 · 运行时默认值为 `8`。示例为 `novarocks.runtime.internal-communication-ingress.worker-threads=8`。

### `novarocks.runtime.task-dispatch-control-permits`

<!-- doc:config novarocks.properties -->

调度任务时供控制工作使用的并发许可数。检查普通发送拥塞时控制更新的进展。

`novarocks.properties` · FE · 正整数 · 运行时默认值为 `4`。示例为 `novarocks.runtime.task-dispatch-control-permits=4`。

### `novarocks.runtime.task-status-subscription-error-budget`

<!-- doc:config novarocks.properties -->

任务状态订阅可容忍的错误预算。排障时看断连和续接，不能解释为 SQL 自动重试次数。

`novarocks.properties` · FE · 正整数 · 运行时默认值为 `8`。示例为 `novarocks.runtime.task-status-subscription-error-budget=8`。

## 任务请求和停机期限

重试初始值不超过最大退避，单次 RPC 超时与最大退避都不能超过累计错误窗口。任务操作的等待不得超出协议能表示的范围。时长还需能在本机单调时钟上表示。启动和关闭用同一套角色目录核查。

### `novarocks.runtime.query-control-pre-start-timeout-ms`

<!-- doc:config novarocks.properties -->

FE 在查询控制尚未启动时的等待限制。超时先核对准备及控制链路。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `30000`。示例为 `novarocks.runtime.query-control-pre-start-timeout-ms=30000`。

### `novarocks.runtime.query-control-task-update-retry-error-duration-ms`

<!-- doc:config novarocks.properties -->

更新任务时允许累计重试的错误窗口。调大不能延长原语句已有的更早期限。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `30000`。示例为 `novarocks.runtime.query-control-task-update-retry-error-duration-ms=30000`。

### `novarocks.runtime.query-control-task-update-retry-initial-backoff-ms`

<!-- doc:config novarocks.properties -->

任务更新第一次重试前的退避，检查与最大退避的关系。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `100`。示例为 `novarocks.runtime.query-control-task-update-retry-initial-backoff-ms=100`。

### `novarocks.runtime.query-control-task-update-retry-max-backoff-ms`

<!-- doc:config novarocks.properties -->

单次任务更新重试的最大退避。与初始退避、累计错误窗口一起检查。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `1000`。示例为 `novarocks.runtime.query-control-task-update-retry-max-backoff-ms=1000`。

### `novarocks.runtime.query-control-task-update-rpc-timeout-ms`

<!-- doc:config novarocks.properties -->

一次任务更新 RPC 的等待时限。区分本次传输超时和连续错误耗尽。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `5000`。示例为 `novarocks.runtime.query-control-task-update-rpc-timeout-ms=5000`。

### `novarocks.runtime.task-operation-create-wait-cap-ms`

<!-- doc:config novarocks.properties -->

任务创建操作等待上限。等待结束仍需核对原操作的结果。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `15000`。示例为 `novarocks.runtime.task-operation-create-wait-cap-ms=15000`。

### `novarocks.runtime.task-operation-update-wait-cap-ms`

<!-- doc:config novarocks.properties -->

任务更新操作等待上限，不等于累计重试窗口。对照原任务和请求的响应。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `5000`。示例为 `novarocks.runtime.task-operation-update-wait-cap-ms=5000`。

### `novarocks.server.coordinator-drain-timeout-ms`

<!-- doc:config novarocks.properties -->

FE 主动排空阶段的等待时间。先停止新流量，再看存量查询和客户端拉取是否结束。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `300000`。示例为 `novarocks.server.coordinator-drain-timeout-ms=300000`。

### `novarocks.server.coordinator-cleanup-timeout-ms`

<!-- doc:config novarocks.properties -->

FE 后续清理阶段的等待预算。检查停止日志里的 `NOVAROCKS_ROLE_FINAL_TIMEOUT`，即使进程返回 0 也要区分正常排空与最终超时。

`novarocks.properties` · FE · 正整数毫秒 · 运行时默认值为 `30000`。示例为 `novarocks.server.coordinator-cleanup-timeout-ms=30000`。

## 文件读取与扫描

使用同一快照和查询比较实际读取字节、请求数、扫描等待与节点内存。`-ms` 是整数毫秒，`-bytes` 和下列缓冲大小为整数字节。等值过滤条件、文件布局和缓存冷热都会影响结果。

### `novarocks.runtime.cache.page-cache-capacity`

<!-- doc:config novarocks.properties -->

BE 精确文件范围缓存容量。0 关闭。正值从节点池可用量扣除，需具备分配观测，重启后为空。核对[缓存指标](../administration/metrics-migration.md#worker-文件缓存指标)。

`novarocks.properties` · BE · 非负整数字节 · 运行时默认值为 `0`。示例为 `novarocks.runtime.cache.page-cache-capacity=0`。

### `novarocks.runtime.connector-split-initial-dynamic-filter-wait-cap-ms`

<!-- doc:config novarocks.properties -->

FE 在生成 Connector 初始分片时等待动态过滤器的上限。0 不增加这段等待，过滤器是否产生还取决于计划。

`novarocks.properties` · FE · 非负整数毫秒 · 运行时默认值为 `1000`。示例为 `novarocks.runtime.connector-split-initial-dynamic-filter-wait-cap-ms=1000`。

### `novarocks.runtime.io-coalesce-read-enable`

<!-- doc:config novarocks.properties -->

控制相邻读请求的合并。关闭后对照读请求数和放大字节。

`novarocks.properties` · FE、BE · 布尔 · 运行时默认值为 `true`。示例为 `novarocks.runtime.io-coalesce-read-enable=true`。

### `novarocks.runtime.io-coalesce-read-max-buffer-size`

<!-- doc:config novarocks.properties -->

合并读取的缓冲区上限，须可寻址。观察合并后单次读取量和内存峰值。

`novarocks.properties` · FE、BE · 正整数字节 · 运行时默认值为 `8388608`。示例为 `novarocks.runtime.io-coalesce-read-max-buffer-size=8388608`。

### `novarocks.runtime.io-coalesce-read-max-distance-size`

<!-- doc:config novarocks.properties -->

允许合并的最大间隔字节数。间隔越大，越可能把不需要的中间区域一起读取。

`novarocks.properties` · FE、BE · 非负整数字节 · 运行时默认值为 `1048576`。示例为 `novarocks.runtime.io-coalesce-read-max-distance-size=1048576`。

### `novarocks.runtime.prefetch-input-bytes-per-stream`

<!-- doc:config novarocks.properties -->

为每个扫描流准备输入的字节预算。按并发流数检查实际峰值。

`novarocks.properties` · BE · 正整数字节 · 运行时默认值为 `67108864`。示例为 `novarocks.runtime.prefetch-input-bytes-per-stream=67108864`。

### `novarocks.runtime.prefetch-max-candidates`

<!-- doc:config novarocks.properties -->

扫描预取候选数量上限。检查候选过多时的排队和无效读取。

`novarocks.properties` · BE · 正整数 · 运行时默认值为 `4`。示例为 `novarocks.runtime.prefetch-max-candidates=4`。

### `novarocks.runtime.prefetch-pause-release-ms`

<!-- doc:config novarocks.properties -->

暂停后释放扫描预备资源的等待时间。结合恢复后的重新准备次数观察。

`novarocks.properties` · BE · 正整数毫秒 · 运行时默认值为 `500`。示例为 `novarocks.runtime.prefetch-pause-release-ms=500`。

### `novarocks.runtime.prefetch-progress-bucket-ms`

<!-- doc:config novarocks.properties -->

扫描进度统计的时间粒度。需能整除 rearm 时间，改变时一并检查重启用间隔。

`novarocks.properties` · BE · 正整数毫秒 · 运行时默认值为 `100`。示例为 `novarocks.runtime.prefetch-progress-bucket-ms=100`。

### `novarocks.runtime.prefetch-rearm-ms`

<!-- doc:config novarocks.properties -->

重新允许预取前的间隔，必须是进度时间粒度的整数倍。检查短暂停顿后的读请求。

`novarocks.properties` · BE · 正整数毫秒 · 运行时默认值为 `500`。示例为 `novarocks.runtime.prefetch-rearm-ms=500`。

### `novarocks.runtime.runtime-filter-scan-wait-time-ms-override`

<!-- doc:config novarocks.properties -->

覆盖运行时过滤器的扫描等待设置。建议先省略，诊断时对照同一计划的扫描启动时间。负值能解析不代表关闭过滤。

`novarocks.properties` · BE · 有符号整数，毫秒 · 缺省时不覆盖执行设置。示例为 `novarocks.runtime.runtime-filter-scan-wait-time-ms-override=100`。

### `novarocks.runtime.runtime-filter-wait-timeout-ms-override`

<!-- doc:config novarocks.properties -->

覆盖运行时过滤器的等待超时。和开始分片前的等待分别观察，不改变是否允许放置过滤器。

`novarocks.properties` · BE · 有符号整数，毫秒 · 缺省时不覆盖执行设置。示例为 `novarocks.runtime.runtime-filter-wait-timeout-ms-override=100`。

### `novarocks.runtime.scan-range-process-window`

<!-- doc:config novarocks.properties -->

进程级扫描范围窗口。不能小于每个来源的窗口。核对同时处理的范围数。

`novarocks.properties` · BE · 正整数 · 运行时默认值为 `16`。示例为 `novarocks.runtime.scan-range-process-window=16`。

### `novarocks.runtime.scan-range-queue-capacity`

<!-- doc:config novarocks.properties -->

扫描范围队列容量。等待任务增多时核对窗口、队列和下游处理速率。

`novarocks.properties` · BE · 正整数 · 运行时默认值为 `128`。示例为 `novarocks.runtime.scan-range-queue-capacity=128`。

### `novarocks.runtime.scan-range-source-window`

<!-- doc:config novarocks.properties -->

单个来源的扫描范围窗口，不能超过进程窗口。检查多来源竞争时的实际并发。

`novarocks.properties` · BE · 正整数 · 运行时默认值为 `4`。示例为 `novarocks.runtime.scan-range-source-window=4`。

## 本地交换与结果保留

每个 Root 在途结果与进程总额度要一起核对，保留字节包括执行中仍由本地持有的输入和输出。结合[结果保留](../administration/resources.md#root-保留与大快照)检查慢客户端、快照和真实释放时间。

### `novarocks.runtime.local-exchange-buffer-mem-limit-per-driver`

<!-- doc:config novarocks.properties -->

每个 driver 本地交换的内存限制。不要直接用缓冲上限推算实际驻留量。

`novarocks.properties` · BE · 非负整数字节 · 运行时默认值为 `134217728`。示例为 `novarocks.runtime.local-exchange-buffer-mem-limit-per-driver=134217728`。

### `novarocks.runtime.local-exchange-max-buffered-rows`

<!-- doc:config novarocks.properties -->

本地交换可缓存行数设置，默认 −1。与按字节的限制分开核对，宽行尤其要观察缓冲占用。

`novarocks.properties` · BE · 有符号整数，行 · 运行时默认值为 `-1`。示例为 `novarocks.runtime.local-exchange-max-buffered-rows=-1`。

### `novarocks.runtime.result-retained-bytes-per-process`

<!-- doc:config novarocks.properties -->

本进程所有 Root 共同使用的结果保留上限，不能小于单个 Root 上限。

`novarocks.properties` · BE · 正整数字节 · 运行时默认值为 `4294967296`。示例为 `novarocks.runtime.result-retained-bytes-per-process=4294967296`。

### `novarocks.runtime.result-retained-bytes-per-root`

<!-- doc:config novarocks.properties -->

每个 Root 的保留上限。过小可能阻塞大结果，核对每个输入批次和实际保留的对象。

`novarocks.properties` · BE · 正整数字节 · 运行时默认值为 `16777216`。示例为 `novarocks.runtime.result-retained-bytes-per-root=16777216`。

### `novarocks.runtime.root-result-producer-positions`

<!-- doc:config novarocks.properties -->

结果生产者可注册的位置数。容量需要容纳活跃与交叠的注册，不能当作线程数。

`novarocks.properties` · BE · 正整数 · 运行时默认值为 `648`。示例为 `novarocks.runtime.root-result-producer-positions=648`。

### `novarocks.runtime.root-result-producer-stack-bytes`

<!-- doc:config novarocks.properties -->

每个结果生产线程的栈大小，低于 1 MiB 会被拒绝。增大时一起核对线程数量和进程上界。

`novarocks.properties` · BE · 正整数字节 · 运行时默认值为 `1048576`。示例为 `novarocks.runtime.root-result-producer-stack-bytes=1048576`。

### `novarocks.runtime.root-result-producer-threads`

<!-- doc:config novarocks.properties -->

结果生产者线程数。检查生产位置是否足够和下游是否拉取，避免误判为扫描并行度不足。

`novarocks.properties` · BE · 正整数，线程数 · 运行时默认值为 `1`。示例为 `novarocks.runtime.root-result-producer-threads=1`。
