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

# 语句、内存和交换配置

[按完整键名查找](keys.md) · [配置预检](roles.md) · [配置总览](README.md)

部署键按文件和角色读取。这里的时长示例用 ms、s、m、h、d 等后缀，数据量用 B、kB、MB、GB 等，不能互换。修改后分别预检和重启受影响的角色，从新连接查看默认值。实测在同一套 1 FE + 3 BE 配置中将 FE 的 `enable-dynamic-filtering` 从 true 改为 false 后，新连接的当前值和默认值都变为 false。

## 分片的缓存亲和

为 Iceberg 目录启用 [文件系统缓存](../administration/resources.md#文件系统缓存)后，FE 优先把相同文件范围交给稳定的一组 Worker。两个设置都写在角色的 `config.properties` 中，目录属性和会话属性均不能覆盖。更改后重新预检并重启相应角色。

### `node-scheduler.cache-preferred-hosts-count`

<!-- doc:config config.properties -->

`config.properties` · 仅 FE · 整数 1 至 2147483647 · 默认值为 `2`。例如 `node-scheduler.cache-preferred-hosts-count=1` 可让小范围的重复读取集中到一台 Worker。只从本次扫描已经选定且符合目录条件的进程里选。合格进程数不足时全部入选。首选集合内先选未取走权重最轻的 Task，平手轮转。关闭偏好时仍校验数量。

### `node-scheduler.optimized-local-scheduling`

<!-- doc:config config.properties -->

`config.properties` · FE 和 BE · 布尔值 · 默认值为 `true`。由 FE 的设置决定是否优先选取首选节点。BE 接受并校验该值，对派发没有影响。要保留磁盘缓存并观察普通负载轮转，可在 FE 写 `node-scheduler.optimized-local-scheduling=false`。目录的 `fs.cache.ttl=0s` 则停用页复用，仍可按范围选址。

排查重复回源时，先核对 FE 的生效值、两次查询的目录版本、文件范围和可用 Worker。不同安装宜使用不同且稳定的 `node.id`。首选端都已满时，NovaRocks 允许其他目标接收，Trino 484 在部分情况下会等待。再用同一查询的 `bytesReadFromCache` 与 `bytesReadExternally` 核对实际命中和回源，热读仍计入物理扫描量。

## 排队、语句与查询历史

修改前先取查询 ID 和 [system.runtime.queries](../sql-statements/system-tables.md) 的状态、时间和错误列。区分排队、执行、客户端拉取与历史清退。会话覆盖可在 [SHOW SESSION](../sql-statements/show-session.md) 中查证。

### `query.max-concurrent-queries`

<!-- doc:config config.properties -->

默认全局组同时运行的语句数上限。启用[文件资源组](../administration/resources.md#启用文件资源组)后只校验，不生效。调低时先看排队时长和内存，不能从 BE 数量推算许可数。

`config.properties` · FE · 1 至 2147483647 条 · 默认值为 `1000`。示例为 `query.max-concurrent-queries=100`。

### `query.max-queued-queries`

<!-- doc:config config.properties -->

默认全局组的等待名额。满队后新语句可能被拒绝，不能将此项设置为 0 关闭排队。启用[文件资源组](../administration/resources.md#启用文件资源组)后只校验，不生效，可用组内的 `maxQueued` 设置零等待。

`config.properties` · FE · 1 至 2147483647 条 · 默认值为 `5000`。示例为 `query.max-queued-queries=200`。

### `query.max-length`

<!-- doc:config config.properties -->

限制 SQL 文本长度。补充字符会占两个码元。请求超长时区分代理字节限制和 SQL 限制。

`config.properties` · FE · 0 至 1000000000 个 UTF-16 码元 · 默认值为 `1000000`。示例为 `query.max-length=1000000`。

### `query.max-run-time`

<!-- doc:config config.properties -->

单条语句总体运行时限，包含排队。设为 0 没有正常运行余量。核对会话 query_max_run_time 和客户端独立截止时间。

`config.properties` · FE · 非负时长 · 默认值为 `100d`。示例为 `query.max-run-time=30m`。

### `query.max-planning-time`

<!-- doc:config config.properties -->

单段规划的时限，不含排队、名称解析和执行。`EXPLAIN` 和 `ANALYZE` 同样受限。到期时报 `EXCEEDED_TIME_LIMIT`。核对会话 [query_max_planning_time](session-usage.md#query_max_planning_time) 和总时限 `query.max-run-time`，先到的那个生效。

`config.properties` · FE · 非负时长 · 默认值为 `10m`。示例为 `query.max-planning-time=5m`。

### `query-manager.required-workers`

<!-- doc:config config.properties -->

需要 BE 的语句开始规划前要求的合格台数。优化器按等到时的台数估算代价，想让计划至少按几台估算就设为几。设得比集群台数大时，这类语句全部等满后失败。不等待的语句和占用名额的影响见[等待 worker 上线](../administration/resources.md#等待-worker-上线)。核对会话 [required_workers_count](session-usage.md#required_workers_count)。

`config.properties` · FE · 正整数 · 默认值为 `1`。示例为 `query-manager.required-workers=3`。

### `query-manager.required-workers-max-wait`

<!-- doc:config config.properties -->

一条语句等待 BE 的最长时间。等满仍不够时报 `GENERIC_INSUFFICIENT_RESOURCES`，设为 `0s` 时台数不足立即报错。等待计入 `query.max-run-time`，不计入 `query.max-planning-time`。核对会话 [required_workers_max_wait_time](session-usage.md#required_workers_max_wait_time)。

`config.properties` · FE · 非负时长 · 默认值为 `5m`。示例为 `query-manager.required-workers-max-wait=30s`。

### `query.client.timeout`

<!-- doc:config config.properties -->

客户端不继续拉取结果时的等待。确认客户端持续跟随 nextUri，避免把中间页当成终页。

`config.properties` · FE · 至少 1 秒的时长 · 默认值为 `5m`。示例为 `query.client.timeout=5m`。

### `query.max-history`

<!-- doc:config config.properties -->

FE 已完成查询的历史目标数量。和最小寿命一起生效，不能按某时刻的记录数判断是否超限。

`config.properties` · FE · 0 至 2147483647 条 · 默认值为 `100`。示例为 `query.max-history=200`。

### `query.min-expire-age`

<!-- doc:config config.properties -->

已完成查询清退前的最小年龄。降低会缩短可排查窗口，需要长期审计时另行保存记录。

`config.properties` · FE · 非负时长 · 默认值为 `15m`。示例为 `query.min-expire-age=15m`。

### `query.reported-rule-stats-limit`

<!-- doc:config config.properties -->

[查询详情](../administration/observations.md#规划时间花在哪里)的 `optimizerRulesSummaries` 最多返回多少条，按耗时从大到小取。它只影响返回的条数，不影响累计统计。

`config.properties` · FE · 至少 1 条 · 默认值为 `10`。示例为 `query.reported-rule-stats-limit=20`。

### `max-recursion-depth`

<!-- doc:config config.properties -->

递归查询深度基准，超过可用深度需先检查递归终止条件。核对 max_recursion_depth。

`config.properties` · FE · 正整数，层 · 默认值为 `10`。示例为 `max-recursion-depth=8`。

### `optimizer.skip-redundant-sort`

<!-- doc:config config.properties -->

是否跳过没有读者能观察到的查询排序。判断范围见 [ORDER BY、OFFSET 和 LIMIT](../sql-statements/select.md#order-byoffset-和-limit)。旧 SQL 依赖子查询的输出次序时，可以先设为 false，改好 SQL 后再恢复。单条语句可用会话属性 [skip_redundant_sort](session-usage.md#skip_redundant_sort) 覆盖。写在 BE 上也会校验取值，但只有 FE 使用。

`config.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `optimizer.skip-redundant-sort=false`。

### `distributed-sort`

<!-- doc:config config.properties -->

是否把一次全局排序分给多个节点和线程。开启时，每个 BE 先在多条线程上各自排好收到的行，再归并成一条有序流，最后由一个节点归并各 BE 的结果。关闭时，所有行先集中到一个节点，由一条线程排序。结果和次序不变。单条语句可用会话属性 [distributed_sort](session-usage.md#distributed_sort) 覆盖。写在 BE 上也会校验取值，但只有 FE 使用。

`config.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `distributed-sort=false`。

### `query.execution-policy`

<!-- doc:config config.properties -->

新会话的 [`execution_policy`](session-usage.md#execution_policy) 默认值。改后用新连接的 SHOW SESSION 核对。

`config.properties` · FE · `phased` 或 `all-at-once` · 默认值为 `phased`。示例为 `query.execution-policy=all-at-once`。

### `enable-dynamic-filtering`

<!-- doc:config config.properties -->

是否允许为适用的查询放置动态过滤器。重启后新连接查 enable_dynamic_filtering，再对比同一查询的计划。

`config.properties` · FE · 布尔 · 默认值为 `true`。示例为 `enable-dynamic-filtering=false`。

### `sql.forced-session-time-zone`

<!-- doc:config config.properties -->

强制会话时区，未设时核对客户端请求。用 current_timestamp 查看新连接实际时区。

`config.properties` · FE · 非空时区名 · 没有默认值。示例为 `sql.forced-session-time-zone=UTC`。

## 进程和查询内存

这里的 P 是本进程的有效内存上界。核对容器配额与角色预检，避免把宿主机总内存套给每个进程。按[内存观察](../administration/resources.md)检查池容量、占用、查询上限和拒绝原因。

### `novarocks.runtime.mem-limit`

<!-- doc:config novarocks.properties -->

百分比按进程识别的可见内存计算。当前实现再乘 0.9 并以可见内存为上限。固定值如 `5G` 同样参与折算，见[两套算例](../deployment/sizing.md)。

`novarocks.properties` · FE、BE · 进程上界，百分比或带单位的大小 · 默认值为 `90%`。示例为 `novarocks.runtime.mem-limit=80%`。

### `memory.heap-headroom-per-node`

<!-- doc:config config.properties -->

为未纳入池统计的内存预留空间。Worker 从进程上界扣除该预留后，余量必须足以容纳单查询上限。

`config.properties` · BE，资源保护 · 百分比或固定数据量 · 省略时按 P 的 30% 计算。示例为 `memory.heap-headroom-per-node=30%`。

### `query.max-memory-per-node`

<!-- doc:config config.properties -->

该项仅在 BE 显式设置。当前 FE 虽能识别声明，显式设置会因无法提供这一保护而报 `UnfulfilledProtection`。由 worker 约束每个查询的节点内存，不能超过节点池容量。会话还可降低，不能把它当成集群总量。

`config.properties` · 只在 BE 显式设置 · 正的百分比或数据量。BE 省略时按 P 的 30% 计算。可用 `query.max-memory-per-node=25%` 做[分角色预检](lookup.md#声明角色和允许设置的角色)。

### `query.max-memory`

<!-- doc:config config.properties -->

限制整个逻辑查询的用户内存，和每节点限制分别核对。触发时查同一查询在所有参与节点的占用。

`config.properties` · FE，资源保护 · 正数据量 · 默认值为 `20GB`。示例为 `query.max-memory=10GB`。

### `query.max-total-memory`

<!-- doc:config config.properties -->

限制集群查询总内存，默认用户上限下为 40GB。改变 query.max-memory 时重新检查两者关系。

`config.properties` · FE，资源保护 · 正数据量，不低于用户上限 · 缺省时取用户上限的两倍。示例为 `query.max-total-memory=20GB`。

### `query.low-memory-killer.policy`

<!-- doc:config config.properties -->

前者按池受阻节点的保留量选择，后者合并可用节点的保留量。none 不受支持，查终止原因与节点压力。

`config.properties` · FE · total-reservation-on-blocked-nodes 或 total-reservation · 默认值为 `total-reservation-on-blocked-nodes`。示例为 `query.low-memory-killer.policy=total-reservation`。

### `novarocks.runtime.optimizer-query-mem-limit-bytes`

<!-- doc:config novarocks.properties -->

限制单次优化阶段的内存使用。与 BE 实际读取和哈希表占用分开观察，检查规划失败与规划复杂度。

`novarocks.properties` · FE · 非负整数字节 · 运行时默认值为 `2147483648`。示例为 `novarocks.runtime.optimizer-query-mem-limit-bytes=2147483648`。

## 交换与任务存活

任务状态保留与跨节点传输分别处理。对照 [资源参数](../administration/resources.md) 检查队列、客户端拉取及任务错误。内部 RPC 的单次报文大小另见[运行时](runtime-keys.md)。

### `driver.max-page-partitioning-buffer-size`

<!-- doc:config config.properties -->

限制单个 driver 在分页分区时用于缓冲的数据。分区多时同时检查发送阻塞和每个执行节点的内存。

`config.properties` · BE · 正数据量 · 默认值为 `32MB`。示例为 `driver.max-page-partitioning-buffer-size=32MB`。

### `task.max-local-exchange-buffer-size`

<!-- doc:config config.properties -->

每个本地交换的所有分区共用一个字节水位。UNION ALL 和 Writer 的每条汇聚队列分别应用同一设置。达到水位后暂停接收新批次，降到水位以下后恢复。增加并行度不会提高水位。

`config.properties` · BE · 正数据量 · 默认值为 `128MB`。示例为 `task.max-local-exchange-buffer-size=128MB`。

### `exchange.max-buffer-size`

<!-- doc:config config.properties -->

限制每个交换接收实例的在途载荷字节。接收慢时对照上下游等待，避免直接乘为进程总预算。

`config.properties` · BE · 正数据量 · 默认值为 `32MB`。示例为 `exchange.max-buffer-size=32MB`。

### `exchange.max-response-size`

<!-- doc:config config.properties -->

接收 Worker 在登记响应中返回本项与消息上限的较小值，作为发送方的合包目标。计入完整的 protobuf 信封、数据项、结束和后续需求。若订阅先送达信用，或首项连信封已超过目标，发送端先单独发送该项。调小目标只影响合包。

`config.properties` · BE · 至少 `1MB` · 默认值为 `16MB`。例如 `exchange.max-response-size=1.5MB` 表示 1,572,864 字节。

### `exchange.http-client.max-response-content-length`

<!-- doc:config config.properties -->

接收 Worker 对每条 Exchange 推送请求执行的硬上限，含 protobuf 信封，另计五字节 gRPC 帧头。登记时按单项扣除必要信封，超限会使查询因资源不足失败。生产端按编码后 2 MiB 的目标重切多行批次，单行可以超过目标。过小的接收上限也可能拒绝每行单独都能放下的多行批次。

`config.properties` · BE · 大于单项必要信封且不超过 4,294,967,295 字节 · 默认值为 `64MB`。此前通过普通请求上限放宽投递到 128 MiB 的部署，升级时请在接收端设置 `exchange.http-client.max-response-content-length=128MB`。同理，若要收紧到 32 MiB，请设置 `32MB`。

### `exchange.http-client.max-content-length`

<!-- doc:config config.properties -->

[Exchange 消息上限](#exchangehttp-clientmax-response-content-length)的别名。两个拼写只能选一个。

### `sink.max-buffer-size`

<!-- doc:config config.properties -->

约束发送端可缓冲的载荷。消费者不读时会出现背压，调大前先检查下游。

`config.properties` · BE · 正数据量 · 默认值为 `32MB`。示例为 `sink.max-buffer-size=32MB`。

### `retry-policy`

<!-- doc:config config.properties -->

FE 只支持默认值 `NONE`。显式设置 `QUERY` 或 `TASK` 会在启动时失败。对应会话属性 `retry_policy` 也只接受 `NONE`。语句失败时要先核对远端写入结果。下方的远端任务通信错误窗口不授权重新执行语句。

### `query.remote-task.max-error-duration`

<!-- doc:config config.properties -->

FE 对远端任务操作、状态订阅、查询结果读取和远端清理分别计时。操作从首次可发起算，等待连接和退避也占用窗口。清理从首次清理决定起另计同长窗口。

状态订阅从本轮第一次失败起算。再次失败时，若已连续失败至少 3 次且窗口已满，FE 就放弃观察。首次追平或收到更新的书签后重新计数。只打开连接或收到普通状态帧不会清零。

从 BE 读取查询结果用同样的规则，也从本轮第一次失败起算。任何正常回复都会重新计数，包括“还没有数据”。
网络在窗口内恢复时，查询从中断处继续，已返回的行不会重复。负责返回结果的 BE 退出时，查询约在一个窗口之后报错。
需要更快失败时可以调小这个值，任务操作和状态订阅的容忍时间也会一起缩短。

`EXPLAIN ANALYZE` 从计算完成起最多用这么久等待最终统计。到时仍缺的统计会在输出中写明，语句照常返回。
[网页的查询详情](../administration/web-ui.md#阶段和-task)也用这个期限等待最终统计。SQL 客户端不等。

`config.properties` · FE · 至少 1 毫秒的时长 · 默认值为 `1m`。示例为 `query.remote-task.max-error-duration=1m`。

### `task.client.timeout`

<!-- doc:config config.properties -->

BE 等待任务客户端恢复联系的时长。打开或关闭网页不影响它。建议让它明显大于 FE 的 `query.remote-task.max-error-duration`，默认是后者的两倍。两端独立计时，任一端都可能先放弃。

换算前就按 5 秒比较，`4.9999s` 也会被拒绝。升级前先把更小的值调到 `5s` 以上。

`config.properties` · BE · 至少 5 秒的时长 · 默认值为 `2m`。示例为 `task.client.timeout=2m`。

### `task.info.max-age`

<!-- doc:config config.properties -->

任务结束后，[网页弹窗](../administration/web-ui.md#打开一个-task)还能读到它的明细多久。从任务进入结束状态起算，读取不延长。

设为 `0s` 时，任务一结束就点不开。已经打开的弹窗不受影响，查询详情、阶段统计和 `EXPLAIN ANALYZE` 仍然完整。它与 `task.client.timeout` 没有大小要求。查不到旧任务不代表原语句没有下发过。

`config.properties` · BE · 不小于 0 的时长 · 默认值为 `5m`。示例为 `task.info.max-age=5m`。

### `task.info-update-interval`

<!-- doc:config config.properties -->

运行中的任务隔多久更新一次诊断信息，包括开始和结束时间、阻塞时间和待发送的数据量。任务结束时立即带出最后的值，不等下一个周期。

任务状态、用量和配额按原来的节奏上报，不受影响。状态上报本身至少相隔 250 毫秒，所以设得更小，页面也不会更快。

`config.properties` · FE · 1 毫秒到 10 秒的时长，含两端 · 默认值为 `3s`。示例为 `task.info-update-interval=3s`。

### `task.cpu-timer-enabled`

<!-- doc:config config.properties -->

是否计量这台 BE 上任务的 CPU 时间。

关闭后，这台 BE 不再贡献任何 CPU 时间。任务、阶段、查询和首页累计的 CPU 都会少算，[资源组的 CPU 配额](../administration/resources.md#配置-cpu-与物理扫描配额)也不会因它消耗。执行时间和物理读取量照常统计。使用 CPU 配额时，所有 BE 都应保持开启。

`config.properties` · BE · 布尔值 · 默认值为 `true`。示例为 `task.cpu-timer-enabled=true`。

### `task.per-operator-cpu-timer-enabled`

<!-- doc:config config.properties -->

是否把 CPU 时间拆到每个算子。需要 `task.cpu-timer-enabled` 同时开启。

关闭后，这台 BE 上各算子的 CPU 显示为 0，任务的 CPU 总量不变。算子的执行时间照常统计。

`config.properties` · BE · 布尔值 · 默认值为 `true`。示例为 `task.per-operator-cpu-timer-enabled=true`。

### `task.termination-timeout`

<!-- doc:config config.properties -->

限制取消或失败后本地等待任务结束的时间。达到截止点时仍可能有后台工作，查排空日志和实际资源归还。

`config.properties` · FE、BE · 至少 1 毫秒的时长 · 默认值为 `1m`。示例为 `task.termination-timeout=1m`。

### `shutdown.grace-period`

<!-- doc:config config.properties -->

控制[远程下线 worker](../administration/lifecycle.md#平滑下线一台-worker) 时的两段固定等待。第一段在公布下线之后，让 FE 停止放置新任务。第二段在本地工作全部结束之后，让 FE 读完最终状态。收到 SIGTERM 时不使用这个值。写在 FE 上可以启动，但不起作用，配置报告标为 `accepted-no-effect`。

设为 `0s` 时没有这两段等待，已经发出、还没到达的任务可能失败，只适合确认没有流量的节点。

`config.properties` · FE、BE · 不小于 0 的时长 · 默认值为 `2m`。示例为 `shutdown.grace-period=2m`。
