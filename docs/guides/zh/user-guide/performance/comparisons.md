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

# 如何判断一个选项是否改善查询

[两表计划](walkthrough.md) · [Session 参考](../configuration/session.md) · [连接顺序实验](ssb.md)

## 只改变运行时过滤

在已准备好[两张表](README.md#先核对数据)的独立 CLI 会话中运行。两次都用同一详细程度，第一组开启动态过滤，第二组关闭。若所在集群不允许修改该设置，保留实际结果，不要同时调整其他参数。

```sql
SHOW SESSION LIKE 'enable_dynamic_filtering';
SET SESSION novarocks_explain_detail = 'VERBOSE';
SET SESSION enable_dynamic_filtering = true;
SELECT l.k, l.v, r.v FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k=r.k ORDER BY l.k;
EXPLAIN SELECT l.k, l.v, r.v FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k=r.k ORDER BY l.k;
EXPLAIN ANALYZE SELECT l.k, l.v, r.v FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k=r.k ORDER BY l.k;
SET SESSION enable_dynamic_filtering = false;
SELECT l.k, l.v, r.v FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k=r.k ORDER BY l.k;
EXPLAIN SELECT l.k, l.v, r.v FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k=r.k ORDER BY l.k;
EXPLAIN ANALYZE SELECT l.k, l.v, r.v FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k=r.k ORDER BY l.k;
RESET SESSION enable_dynamic_filtering;
RESET SESSION novarocks_explain_detail;
SHOW SESSION LIKE 'enable_dynamic_filtering';
```

本机复核时，两次均得到 `(1,10,100)`、`(2,20,200)`。以下读数来自这批小文件。不同布局、统计、调度和版本可能作出不同选择。

| 观察 | 开启 | 关闭 |
|---|---|---|
| 连接 | BROADCAST 内连接 | 相同 |
| `RUNTIME FILTER GRAPH` | r.k 为生产端，l.k 为消费端 | 没有这条通道 |
| `RuntimeFilterApply` | 输入 3 行，输出 2 行 | 未报告该行 |
| 读取的分片与行组 | 各 2 | 各 2 |
| 整文件裁剪 | 0 | 0 |

这里少了一行进入后续处理，读取的行组没有减少。仅看到过滤图还要确认过滤是否到达扫描端。另一批数据可能在过滤器就绪前已读完。计划未变时保留原结果，按[选项状态](../configuration/lookup.md)核对适用范围。

## 静态条件、统计与连接次序

- 已知范围如 `l.k BETWEEN 1 AND 2` 在规划时便可分析。按[扫描读数](profile.md#核对扫描量)依次比较分区、文件、行组和页。过滤列被转换、文件范围相交或缺少统计时，保留文件是可能的正确行为。打开 `novarocks_enable_connector_static_predicate_pushdown` 也不保证每个条件均被数据源接受。
- 对同一快照先看 `SHOW STATS FOR` 的行数、键的不同值数、空值比例和上下界，再看详细计划采用的来源和估算。写入、更换快照、列类型变化或多列相关性都值得重查。仅在有写权限的专用对象上执行 [ANALYZE](../sql-statements/analyze.md)，记录前后统计，不能假定每一列都会改变。
- 从最内侧的等值键向外对照。先过滤选择性高的维表可减少后续输入，但还要考虑分布、重复键和构建成本。广播向多个执行位置分发一侧，分区交换按键路由，热点键可能集中到一个任务。对照同一阶段各任务的输入与交换量。
- [`join_reordering_strategy`](../configuration/session-usage.md#join_reordering_strategy) 决定能否改变连接次序，[`max_reordered_joins`](../configuration/session-usage.md#max_reordered_joins) 限定一次重排的规模。若实际 Join 树未变，不能只凭耗时变化断言选中了更好的次序。

## 其他变量怎样隔离

| 单独改变的条件 | 先决条件 | 验证和恢复 |
|---|---|---|
| [读取缓存](../administration/resources.md#worker-文件缓存) | 实际执行的 BE 有文件缓存，确认文件标识、缓存预算、是否已填充 | 分别试 `novarocks_enable_scan_datacache` 与 `novarocks_enable_populate_datacache`，每次仅改一项。看每个 BE 的命中、未命中和索引占用。关闭读取不会清空操作系统或存储服务的缓存 |
| [并行度](../configuration/session-usage.md#task_concurrency) | 节点、宿主资源、输入分片和负载相同 | 固定计算宽度与线程数，单独改变 `max_drivers_per_task`。再固定扫描，单独改变 `task_concurrency`。对照实际路数、重叠峰值、CPU 与等待 |
| [MV 改写](../configuration/session-usage.md#novarocks_enable_materialized_view_rewrite) | 视图可读，源快照、候选索引和查询形状满足改写条件 | 只切换开关，检查计划实际读取的对象及等价结果。未命中时先核对[候选恢复](../administration/mv-management-continuation.md) |
| [资源条件](../administration/resources.md) | 已区分队列、单查询上限、节点池、容器和宿主上限 | 固定数据和其他任务，另设隔离集群复查部署值。提高一个上限不会同时提高另一个上限 |

新连接未覆盖过的属性用 `RESET SESSION` 恢复默认，再用 `SHOW SESSION` 核对。已有显式值则恢复该值，或直接结束实验连接。部署选项改回原文件后按角色重启。最后执行[两表清理](README.md#清理与下一步)。SSB 共享数据只按[撤销注册](ssb.md#6-停服和撤销注册)处理。
