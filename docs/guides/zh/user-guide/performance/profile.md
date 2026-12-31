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

# 从慢查询的时间和行数定位瓶颈

[同一投影的完整对照](walkthrough.md) · [统计、分布和调优条件](comparisons.md)

[执行计划入门](README.md) · [查询排障](../administration/troubleshooting.md) · [多表连接实验](ssb.md)

先记下原查询 ID、表的快照、会话属性、实际 BE 数、机器负载和客户端计时范围。下列例子沿用[执行计划入门](README.md#先核对数据)中尚未清理的 `lake.plan_demo.l` 和 `r`。如果原表已经删除，先在独占 Schema 重建。替换下文全部表名。

## 先把三种时间分开

| 观察点 | 能回答的问题 | 误读风险 |
|---|---|---|
| 客户端提交到成功终页 | 用户多久拿到完整结果 | 只记第一行会漏掉其余数据和终页 |
| 原查询的[详情](../administration/queries.md#查询详情与历史)与 `system.runtime.queries` | 是否排队、规划耗时多长、最终状态是什么 | 另跑 EXPLAIN ANALYZE 会产生新 ID 和新的运行条件 |
| `EXPLAIN ANALYZE` 的 Planning、Execution、Rows | 这次复跑的规划、执行和最终输出行数 | 汇总查询返回一行也可能遍历大量输入 |

沿[原查询 ID](../administration/troubleshooting.md#从-sql-找到查询-id)检查排队。如果等待占大头，先核对并发和队列。确定要复跑一条读查询后，再按下面的次序比较。不要把写操作作为试跑。

## 核对扫描量

```sql
SELECT sum(v) FROM lake.plan_demo.l WHERE k BETWEEN 1 AND 2;
EXPLAIN ANALYZE SELECT sum(v) FROM lake.plan_demo.l WHERE k BETWEEN 1 AND 2;
```

命中两行 10 和 20，总和为 30，输出一行。本机 1 FE + 3 BE、三行落在一个 Parquet 行组时，得到下列读数。文件布局改变后这些数字也会变化。

| 可搜索的指标 | 示例 | 含义 |
|---|---:|---|
| `ConnectorManifestsSelected` | 1 | 选中一份要读取的清单 |
| `ConnectorManifestsPrunedByStaticPredicate` | 0 | 查询条件没有排除清单 |
| `ConnectorManifestsPrunedByDynamicFilter` | 0 | 动态过滤没有排除清单 |
| `ConnectorFilesConsidered` | 1 | 协调节点检查了一个候选文件 |
| `ConnectorWholeFilesPruned` | 0 | 没有排除整个文件 |
| `ConnectorSplitsEmitted` | 1 | 生成一份扫描工作 |
| `ConnectorFileRowGroupsRead` | 1 | 读取一个行组 |
| `ConnectorFileRowGroupsPruned` | 0 | 没有跳过行组 |

文件中的 k 是 1、2、3。文件和行组都可能含有目标值，保留它们是合理结果。若实际表扫描过多，先检查分区规则、文件上下界和过滤列的类型，再看[会话设置](../configuration/lookup.md)。只比较过滤后返回几行无法判断节省了多少 I/O。

## 核对 Join 与交换

```sql
EXPLAIN (TYPE DISTRIBUTED)
SELECT l.k, l.v, r.v FROM lake.plan_demo.l l
JOIN lake.plan_demo.r r ON l.k = r.k ORDER BY l.k;
EXPLAIN ANALYZE
SELECT count(*) FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k;
```

第一个计划用于识别输入、连接方式和最后的排序。第二条实际执行计数，输出一行，计数为 2。它不需要返回两个 v 列或做最终排序。做性能对照时必须保留原查询的投影、聚合与排序。

- 先核对 Join 两侧行数和键重复程度。明细意外放大时，按[重复键示例](../sql-statements/join.md)确认正确性。
- 找到 `HASH JOIN` 及数据分发方式。广播会把构建侧发到多个接收方，执行节点数和构建侧大小共同影响代价。多表查询要先看哪两个输入先连接。
- 查 `ExchangeOutput` 的 `scope`、`operator`、`RowsPublished`。比较同一阶段各任务，定位工作集中在少数任务的情况。不要跨不同算子把传输行数直接相加当成输入行数。
- 先比较节点 `act` 里的 `time` 和 `cpu`。二者接近时，瓶颈在计算。扫描节点的 `time` 远大于 `cpu` 时，多半在等存储。含义见[怎样读时间](../sql-statements/explain-analyze.md#怎样读时间)。
- 若 `Profile` 中有 `operator_blocked`、`source_wait`、`exchange_wait`、`scan_io`，结合行数和任务范围判断等待。并行任务时间可能重叠。短查询某些字段可能显示 0，不能由此断言没有发生扫描或传输。

## 一次改变一个条件

在独立 CLI 会话中记录当前值。先用同一 SQL 建立基线，再改变一项，用相同参数和快照重复测量，最后恢复默认设置。

```sql
SHOW SESSION LIKE 'enable_dynamic_filtering';
SET SESSION enable_dynamic_filtering = false;
EXPLAIN ANALYZE
SELECT count(*) FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k;
RESET SESSION enable_dynamic_filtering;
```

这个实验用于确认开关与计划的关系。小表上不保证出现过滤器或产生可测的性能差异。核对原结果和实际计划后，再解释时间变化。

| 要隔离的因素 | 检查的会话属性 |
|---|---|
| 静态谓词和运行时过滤 | `novarocks_enable_connector_static_predicate_pushdown`、`enable_dynamic_filtering`。二者在不同阶段生效 |
| 连接顺序 | [`join_reordering_strategy`](../configuration/session-usage.md#join_reordering_strategy)，做法见 [SSB 实验](ssb.md)。记录实际 Join 树 |
| 缓存 | 记录目录 `fs.cache.enabled`、实际 BE 和冷热状态，对照缓存交付字节与回源字节 |
| 并行度与改写 | `task_concurrency`、`max_drivers_per_task`、`novarocks_enable_materialized_view_rewrite`。调整前记录基线和当前可用资源 |

如果结果的行数、类型、NULL 或金额变化，先暂停性能结论，保留两份原始查询与输出。完成后按[原例清理](README.md#清理与下一步)。

## 扫描与计算并行度

普通 EXPLAIN 给出计划允许的单路或多路及显式约束。要知道实际执行了几路，用 EXPLAIN ANALYZE 找到 `ScanParallelism`，按 Task 和扫描节点分别看。

| 观察项 | 怎样解释 |
|---|---|
| `ConnectorSessionConcurrency`、`ConnectorSessionScanLimit` | 用户显式提出的计算和扫描请求。未设置时省略 |
| `ConnectorWorkerConcurrency`、`ConnectorWorkerScanLimit` | Worker 的显式计算宽度与本机扫描上限。位置分片发送端另列 `ConnectorPositionSenderWidth` |
| `ConnectorDriverThreads`、`ConnectorTaskLimit` | Worker 的 Driver 线程数以及部署与会话共同确定的 Task 扫描上限 |
| `ConnectorScanWidth`、`ConnectorComputeWidth` | 安装的扫描路数、选定的计算宽度。部分下游流水线有自己的单路要求 |
| `ConnectorPeakActiveSplits`、`ConnectorPeakActiveReaders` | 组内同时持有的 Split 和打开的 Reader 各自的峰值。等 I/O 或关闭也会占用名额 |
| `ConnectorTaskPeakActiveSplits` | Task 所有扫描同时持有 Split 的峰值。不同节点的峰值可能出现在不同时刻，勿相加 |

例如十核 Worker 上，计算自动请求可从同规格 FE 过去的 5 路变为 10 路。无分区 INSERT 和 CTAS 中，各个写入 Driver 可以分别开文件和缓冲行组。更多写者可能产生更多小文件并提高峰值内存。用相同输入比较文件数、平均大小、峰值内存和耗时，无法从宽度直接推算涨幅。[`max_drivers_per_task`](../configuration/session-usage.md#max_drivers_per_task) 只收紧扫描。需要限制写入侧计算宽度时，单独调整 [`task_concurrency`](../configuration/session-usage.md#task_concurrency)。
