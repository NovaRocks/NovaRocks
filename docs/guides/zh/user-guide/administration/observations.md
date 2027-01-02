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

# 从一个查询 ID 读懂端点和指标

[集群运维](README.md) · [排队实操](queue.md) · [故障恢复](recovery.md) · [性能分析](../performance/profile.md)

## 先选对进程和时间

启动和停止命令、PID 以及日志目录见 [launcher](launcher.md)。保留节点 ID、进程 ID、版本、采集时刻与时区。以下 HTTP 路径相对角色的主监听。普通管理读、固定管理用户和 SQL 身份的区别见[验证权限](../security/access.md)。示例仅用于受信回环地址，勿公开包含其他用户语句的响应。

| 请求或语句 | 由谁提供 | 读数和限制 |
|---|---|---|
| `GET /v1/info`、`GET /livez`、`GET /readyz`、`GET /cluster-readyz` | 公开信息，健康探针看 FE | 结合[启停顺序](lifecycle.md#启停顺序)区分可达、排空和已有可用计算节点。探针没有报告期望规模 |
| `GET /v1/info/state` | 各角色公开信息 | 本进程的状态，取值为 `ACTIVE` 或 `SHUTTING_DOWN`，与 `/v1/info` 的 `state` 相同。启动是否完成看 `/v1/info` 的 `starting`。worker [平滑下线](lifecycle.md#平滑下线一台-worker)时，阶段看日志中的 `graceful shutdown` |
| `GET /novarocks/v1/workers` | FE 管理，schema 5 | 逐节点读身份、版本、公告年龄 `last_announce_age_ms`、资格和冲突。保留原行和新进程 ID 以区分复用地址 |
| `GET /novarocks/v1/cluster` | FE 管理，schema 8 | `cluster.eligible_worker_count` 是当前可放置数。`workload.governance` 提供该 FE 的排队、执行、[待交付终页](queries.md#单次执行与重提)与结果保留读数 |
| `GET /novarocks/v1/catalogs/activity` | FE 管理，schema 2 | 对照 `catalogs`、`phases`、`unsupported_catalogs` 看目录活动。不能证明某表文件可读 |
| `GET /novarocks/v1/memory/authority` | 本次在 FE 主监听核对，schema 3 | `process_bound_bytes`、`process_resident_bytes` 和分配器字段按字节报告本进程的不同范围。平台缺读数时保留缺项 |
| `system.runtime.queries` | FE SQL，按查询身份和保留记录 | 按 ID 过滤，排队和规划字段带 `_ms`。列表用[这条查询](troubleshooting.md#从-sql-找到查询-id)，不依赖 `GET /v1/query` |
| `GET /v1/query/{id}` | FE SQL，使用有权查看的身份 | 用响应中的 `id` 构造地址，网页见[网页界面](web-ui.md)，编号和缺失原因见[阶段编号和算子统计](queries.md#阶段编号和算子统计)。`state` 的取值见[查询状态](../sql-statements/system-tables.md#systemruntimequeries)。时间有单位后缀，计数按行或 Driver，资源字段有字节单位。`?pruned=true` 可减少返回内容 |
| `DELETE` 当前 `nextUri` 或 `DELETE /v1/query/{id}` | FE 客户端或有权终止查询的调用者 | 对照请求结果、详情和原 ID。管理取消与 SQL 排队的关系见[资源组](resources.md#默认资源组与语句排队) |
| `GET /metrics` | 各进程管理读 | 读取该进程采样值，按 `HELP`、`TYPE` 和标签解释。重启后另建时间序列或正确处理计数复位 |

FE 没有逐台 worker 的 JVM 式状态页或线程列表。单台的内存、任务和线程活动读该进程自己的 `GET /metrics`。[网页界面](web-ui.md#节点详情)可以查看单台的 CPU、内存和查询，线程快照返回 501。

排查 BE 重启时，先按 `control_endpoint` 找到对应行。`last_announcer_process_id` 表示最近一次发送公告的进程。FE 尚未读取该地址的描述符时，`process_id` 可以为空。等 `identity_verified=true` 后，再用 `process_id` 对照新进程的启动日志，并检查 `eligible`。

`/v1/query/{id}` 在已认证情况下返回 410 时，先查历史保留和是否切换过 FE。旧 FE 的 ID 不会让新 FE 重建原内存记录。记录已裁剪时，保留客户端终页和对应进程日志。

## 规划时间花在哪里

`GET /v1/query/{id}` 的 `queryStats.optimizerRulesSummaries` 列出这条查询最耗时的优化步骤，默认前 10 条。条数由 [`query.reported-rule-stats-limit`](../configuration/query-keys.md#queryreported-rule-stats-limit) 决定，`?pruned=true` 时为空数组。规划阶段失败的查询也保留已有的记录。

```bash
curl -fsS -H 'X-Trino-User: root' "$FE/v1/query/$QID" |
  jq '.queryStats.optimizerRulesSummaries'
```

| 字段 | 含义 |
|---|---|
| `rule` | 规则或整体步骤的名字 |
| `invocations` | 规则检查了多少个可能适用的节点。整体步骤每执行一次计 1 |
| `applied` | 其中有多少次改变了计划 |
| `totalTime` | 合计耗时，纳秒 |
| `failures` | 报错次数 |

大多数名字是单条规则，可以用 [`novarocks_disable_optimizer_rules`](../configuration/session-usage.md#novarocks_disable_optimizer_rules) 关掉再比较。`ReorderJoins` 是枚举连接顺序，由 [`join_reordering_strategy`](../configuration/session-usage.md#join_reordering_strategy) 控制。普通半连接和反连接的联合重排也记在这一项里。要单独排除它们，请禁用 `ReorderSemiAntiJoins`。另有三个整体步骤。

| 名字 | 做什么 |
|---|---|
| `CostBasedSearch` | 从候选计划中选出成本最低的一个，包括推导所需的统计 |
| `CommonSubexpressionReuse` | 提取公共子表达式 |
| `RuntimeFilterPushDown` | 决定运行时过滤器放在哪里 |

查询因优化器超时失败时，错误名为 `OPTIMIZER_TIMEOUT`，消息已列出最耗时的几项。要比较全部查询的累计耗时，查 [system.runtime.optimizer_rule_stats](../sql-statements/system-tables.md#systemruntimeoptimizer_rule_stats)。系统表里的 `invocations` 只数真正执行的次数，因此通常小于这里的数字。

## 每轮采样比较什么

```bash
for port in 18040 18041 18042 18043; do
  printf 'port=%s\n' "$port"
  curl -fsS -H 'X-Trino-User: root' "http://127.0.0.1:$port/metrics" |
    grep -E '^novarocks_(node_info|eligible_workers|cluster_memory_missing_members|memory_pool_.*_bytes|memory_waits_active|file_system_cache_.*|detached_work_current|coordinator_result_bytes)'
done
```

| 指标 | 来源、单位和采集时机 | 可用于什么判断 |
|---|---|---|
| `novarocks_eligible_workers` | FE，当次可放置节点数 | 与部署清单和 workers 逐行交叉核对 |
| `novarocks_cluster_memory_missing_members` | FE，本轮缺少可用内存读数的成员数 | 大于零时先排查控制面，不能把缺项作为空闲 |
| `novarocks_coordinator_result_bytes` | FE，按 kind 和 stat 区分当前或峰值字节数 | 结果缓冲、重放及响应可能引用相同内容。避免相加后当作物理常驻量 |
| `novarocks_memory_pool_capacity_bytes`、`novarocks_memory_pool_accounted_bytes`、`novarocks_memory_pool_residual_bytes` | 单个 BE，有效容量、已计入池、作用域关闭后仍存活的字节 | 已计入量包含残留，压力变化还会改变有效容量。与查询峰值、进程 RSS 分开看 |
| `novarocks_memory_waits_active` | BE，当前等候池内存的 Driver 数 | 连续观察等待和可用量，再与执行阶段对照。单次为零不能排除早先等待 |
| `novarocks_file_system_cache_manager`、`novarocks_file_system_cache_bytes` | FE 和 BE 的容量、占用和分来源交付 | 按管理器与实际执行节点对照[缓存指标](metrics-migration.md#文件系统缓存指标) |
| `novarocks_detached_work_current` | 本进程，按 kind 列出已分离但尚无退出确认的工作数 | 判断是否仍有清理。按[原查询日志](metrics-migration.md#按查询定位)查来源 |

同一进程分两次抓取，累计量看增量，瞬时量看区间内走势。采集不可用时查看对应的 `snapshot_available` 类指标。多个进程和各端点没有共同的原子快照。对一次慢查询还需记录结果行、`queryStats`、终页和客户端首末时间，见[性能分析](../performance/profile.md)。
