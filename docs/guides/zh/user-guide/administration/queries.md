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

# 查询详情、终止与外部写入

[从等待到取消的完整示例](queue.md) · [逐项读指标](observations.md)

[集群运维](README.md) · [安全配置](../security/README.md)

查看当前查询、读取详情与取消前先看[按 ID 排查](troubleshooting.md)。下文说明查询结束后仍可能发生的清理、证据保留与超时。

## 参与创建、断流和关闭

coordinator 将共享创建头随首次普通 Apply 发给本次实际使用的 worker。每个 Task 单独接管。
收到 Release 或 Abort 确认表示该参与已封闭，不能据此判断所有工作都已退出。
最终计数来自实际停止的 Task。运行时过滤器信息只在有需求、关闭已确认和计数齐备时按参与短读。暂时没有得到回答时，读取会重试到清理期限为止，查询详情和 `EXPLAIN ANALYZE` 都是如此。
原语句可以先归还许可。统计缺项不会按零填充，迟到的详情也不改写已发布的终页。

在各角色的 `config.properties` 中按需设置以下时长。使用默认值时无需显式添加。

| 角色 | 属性 | 默认值 | 起算条件 |
|---|---|---|---|
| coordinator | `query.remote-task.max-error-duration` | `1m` | 原操作首次可发，含等待连接和退避。状态订阅和结果读取各从本轮首次失败起算，清理从首次清理决定起另计同长窗口，`EXPLAIN ANALYZE` 和查询详情等待最终统计也以这个窗口为限 |
| worker | `task.client.timeout` | `2m` | 没有有效订阅时，从断流和最近有效访问两者较晚的时刻起算。最小为 `5s` |
| worker | `task.info.max-age` | `5m` | Task 首次进入终态。只决定[网页弹窗](web-ui.md#打开一个-task)还能读多久，读取不续期，可以为 `0s` |

部署时分别用 `bin/launcher run --etc-dir DIR --print-config` 检查两端。
调整任一端时，建议让 `task.client.timeout` 明显大于 `query.remote-task.max-error-duration`，默认是两倍。
两端的起算时刻不同，任一端都可能先放弃。`task.info.max-age` 与它们没有大小要求。处理重发所需的记录由 worker 另行保留，不受这个值影响。
单个进程只检查自己负责的属性。创建或单发头默认最多 15 秒，轻操作默认最多 5 秒，
沿用 `novarocks.runtime.task-operation-{create,update}-wait-cap-ms`。重试不能延长原期限。

从 `novarocks.properties` 删除以下旧键。表中省略 `novarocks.runtime.` 前缀，
旧的 `backend` 和 `frontend-workload` 别名一并删除。

| 删除的键 | 现行机制 |
|---|---|
| `task-status-subscription-error-budget` | FE 按 `query.remote-task.max-error-duration` 判断状态订阅的连续失败 |
| `query-control-task-update-retry-error-duration-ms` | 任务更新沿用原操作期限，由 `query.remote-task.max-error-duration` 限定 |
| `task-dispatch-control-permits` | FE 独立推进各段执行，无需配置控制许可数。保留此键将导致预检和启动报 `unknown-key` |
| `task-dispatch-{create,update,lifecycle}-permits`、`task-{query-worker,worker}-max-queued-{operations,bytes}` | 按目标连接实际就绪发送，等待可取消 |
| `task-operation-{max-batch-items,batch-target-encoded-bytes,queue-residence-ms}` | 按真实请求和回复边界组批，等待计入原操作时限 |
| `participation-lease-{min,max}-ms` | 使用当前订阅与有效访问判断失联 |
| `coordinator-workload.logical-{participation-admission-issue-capacity,participation-establish-capacity,remote-cleanup-timeout-ms}` | 首批创建，远端清理独立计时 |

行投递和 split 专用设置继续生效。
各键的真实拼写和角色见[配置矩阵](../configuration/config-support.md)。

升级前保存原版本程序和各角色整套目录，按[升级集群](lifecycle.md#升级集群)切换。
回退时先停止新请求并排空原查询，再整体恢复匹配的旧程序、角色配置和对应版本监控。
核对各 worker 重新登记、清单和就绪状态，再恢复流量。避免混用两版角色或重放提交结果未知的写入。

## 读取结果时 BE 断开

负责返回结果的 BE 短暂断网时，FE 按 `query.remote-task.max-error-duration` 重试读取。恢复后查询继续，
FE 日志记录 `NOVAROCKS_COORDINATOR_ROOT_READ_RECOVERED`，其中的 `failures` 和 `elapsed_ms` 是本次中断的失败次数和时长。
窗口期满仍未恢复时，查询按最后一次失败报错。

| 错误名 | 含义 |
|---|---|
| `REMOTE_HOST_GONE` | 连接断开或被拒绝，BE 换了进程，或原来的执行已不在该 BE 上 |
| `PAGE_TRANSPORT_TIMEOUT` | 读取一直超时 |
| `PAGE_TRANSPORT_ERROR` | 其他传输错误。认证被拒绝也报这个错误，但不重试 |

## 查询详情与历史

在 FE 地址后加 `/v1/query/{id}` 读取原语句详情，其中 `id` 来自初始 SQL 响应。请求携带同一身份头。未启用[网页界面](web-ui.md#启用后客户端链接的变化)时，响应中的 `infoUri` 就是这个地址。启用后它指向网页。记录存在且当前身份有权查看时返回 200，已认证但无权时返回 403，记录缺失时返回 410。`?pruned=true` 只缩减本次响应的字段。查询详情和 `system.runtime.queries` 使用同一索引。

按原查询 ID 查详情。准入器接收申请前，详情省略 `resourceGroupId` 和
`nova.resourceGroupWaitMillis`。接收后即使建组失败或队满，也保留所选路径。
`queryStats.queuedTime` 包含领取前的等待，`nova.resourceGroupWaitMillis` 只计实际排队。
领取运行名额后的状态依次为 `WAITING_FOR_RESOURCES`、`PLANNING`、`STARTING` 和 `RUNNING`，短查询可能跳过其中几个，见[查询状态](../sql-statements/system-tables.md#systemruntimequeries)。
单看 `QUEUED` 无法区分授权和排队。已有 `nova.queuedAt` 且尚无 `nova.dequeuedAt` 才表示仍在队中。
再核对 `nova.grantedAt`、`nova.releasedAt`、`nova.releaseReason` 和结果字节。
每次读取都重新取得准入快照，归还时间可能在稍后的历史详情中才出现。

### 阶段编号和算子统计

`stages` 从交付结果的根阶段开始编号，根是 `<查询 ID>.0`，来源阶段依次是 1、2、3。SQL 分页响应的 `stats.rootStage.stageId`、内存不足错误里的 `Stage N` 和 [EXPLAIN](../sql-statements/explain.md) 的片段号使用同一个号。以前的编号与此不同，按旧编号取值的脚本需要调整。OPTIMIZE 逐组执行时，下一组接着已用过的最大号编排，例如第一组是 0 到 2，第二组就是 3 到 5。`stages` 给出最近一组，更早的组在 `nova.executions` 中只有内部编号。

日志和内部错误使用另一套编号，从同一阶段的 `nova.stageId` 和 `nova.taskId` 读取。两套编号之间没有固定的差值，不能推算。`nova.executions` 里的 `executionId` 也没有变，其中输出执行的 `edges` 与 `stages` 用同一套编号。

每个 Task 的 `nova.operatorSummaries` 按算子位置逐行列出。同一个 `planNodeId` 和 `operatorKind` 可以有多行，按计划节点合计时要先相加。行数不再有固定上限，每行的附加计数仍最多 64 项，超出时标为 `truncated`。

阶段或 Task 带有 `nova.observation` 时，`missing` 列出缺少的内容和原因。

| `reason` | 含义 |
|---|---|
| `pending` | 还在等待，稍后再读 |
| `lost` | 期限内没有得到回答 |
| `truncated` | 内容被截断 |
| `storageUnavailable` | FE 没有内存保留这部分 |
| `unavailable` | worker 没有提供 |
| `conflicting` | 同一阶段的几个 Task 在同一位置报告了不同的算子，阶段合计因此省略。各 Task 自己的行仍然可用 |

`conflicting` 不是正常情况。先核对所有 worker 是否与 coordinator 同一版本，再保留这份详情报告问题。

### 历史保留

在 coordinator 的 `config.properties` 使用 `query.max-history` 和 `query.min-expire-age`，缺省分别为 `100` 和 `15m`。后台检查超过条数的已结束语句，可先裁剪已定稿阶段的重明细，等最早的超数记录达到最小年龄后再移除。未超出条数时，记录可以超过该年龄。

结算时从 FE 服务内存账户尽力保存历史。最小记录仍可查时，详情标记 `storageUnavailable`。完整记录未能保留和显式收缩移除记录分别记入 FE 计数。见 [ADR-0312](../../../../adr/ADR-0312-observe-query-details-from-the-original-statement.md)。

## 客户端超时和查询长度

连接[主监听](../security/README.md#客户端身份与主监听)时按实际地址和 READY 端口配置客户端。

`query.client.timeout` 缺省五分钟，
约束同一查询两次客户端请求的间隔。 `HEAD nextUri` 也刷新间隔。单次响应有 30 秒写出期限，
超时后客户端可重试原页。 `query.max-length` 缺省 1,000,000 UTF-16 code units，
允许值为 0 至 1,000,000,000，超限返回 `QUERY_TEXT_TOO_LARGE`。

## 单次执行与重提

读取 `/novarocks/v1/cluster` 时核对 schema 8。`workload.governance.admitted_queries`
是已授予且尚未归还许可的语句数。`queued_queries` 和 `peak_queued_queries` 是各根合计的实时排队数及同时在队的峰值。
`workload.active.statement` 包含已领取未结算的语句，即使还没有会话。
`workload.governance` 下的 `active_executions` 统计活动执行。
`remote_tracking.active` 是当前跟踪数，`settled_with_evidence` 和 `ended_unknown`
分别累计有证据结清和结束跟踪时远端仍未知的次数。

例如计数命令已发布计数行，客户端还没取统计终页。这时活动语句、授予、排队、执行和远端跟踪
可以都为零，`pending_terminal_deliveries` 仍为 1。等待统计也算在内。并发取页和重放不会多计。
FE 排空会继续等到首次交给 HTTP 或停止等待。降到零不能证明客户端已收到响应。

`result_window_positions` 按客户端、局部、内部、关闭四类列出持有的位置数。
`result_bytes` 和 `peak_result_bytes` 依次记录缓冲、快照、内部数据、重放和响应。
也可读取 `novarocks_coordinator_result_bytes{kind,stat}`。重放和响应可能引用同一载荷。

每段分布式计算最多启动一次。执行中的 worker 退出导致计算失败时，即使尚未返回首行，原请求也会收到错误。同一页重取和同一操作的协议重放仍然有效。可用节点恢复放置资格后，可以另行提交读请求。新请求可能读取不同快照。

容量不足、进程资源限制或 Connector 暂时不可用都可能使 MV 刷新失败。显式提交新的 `REFRESH` 时，系统按原 Pending 记录核验目标、绑定、源窗口和预算。多步命令可能已经产生外部效果。写入提交结果未知时，先核对实际发布结果，禁止盲目重提。详见 [ADR-0329](../../../../adr/ADR-0329-start-each-logical-execution-at-most-once.md)。
