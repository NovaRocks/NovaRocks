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

# EXPLAIN ANALYZE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

运行查询并读取实际统计。

## 语法

```text
EXPLAIN ANALYZE [ VERBOSE ] query
```

只用可执行的查询体。会真正读取数据、占用资源并可能失败。输出列 `Explain String` 含计划和执行用时、行数和 Profile。每个节点的[估算行](explain.md#估算行)可以与实际行数对照。`VERBOSE` 只多显示一行[连接的累计成本](#连接的累计成本)，不改变计划和执行。

查询算完后，语句会等各 Task 的最终统计到齐再返回。暂时连不上的 worker 会重试，最迟等到
[`query.remote-task.max-error-duration`](../configuration/query-keys.md)，默认一分钟，从计算完成算起。
到时仍缺的统计在 `Diagnostics` 行中逐项写明，查询不会因此失败。等待期间可以取消，语句时限也照常生效。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
EXPLAIN ANALYZE SELECT sum(id) FROM lake.demo_shop.sales;
```

`Rows: 1` 是聚合输出的行数。直接运行 SELECT 得到 3，输入是两行。任务并行时各任务时间求和不能当作墙上时间。

## 怎样读时间

每个计划节点的 `act` 给出实际执行情况。

| 字段 | 含义 |
|---|---|
| `time` | 执行时间。把这个节点在所有 Task 和线程上接收输入、取输出和收尾的时间相加 |
| `cpu` | 其中占用 CPU 的时间。worker 关闭 [CPU 计时](../configuration/query-keys.md#taskcpu-timer-enabled)时为 0 |
| `rows` | 这个节点产出的行数，全部 Task 相加。worker 的统计缺失或不完整时显示 `unavailable` |

例如下面的聚合读入 120 行，得到 4 组。`rows` 是 4。同一个节点在线程之间转发的行不计入，连接和 `UNION ALL` 也一样。

```text
HASH AGGREGATE (GLOBAL) ...
  act={rows=4, ...}
```

有些内容按 Task 分别列出，例如合并有序数据的节点和 `Diagnostics` 行。`Task 0.1.0` 依次是阶段 0、分区 1、尝试 0，与[网页的 Task ID](../administration/web-ui.md#编号) 去掉查询 ID 后相同。

例如一个节点有两个线程，各执行 3 秒，`time` 就是 6 秒，不是 3 秒。节点越并行，`time` 可以超过语句用时越多。

- 扫描等待当前这批数据读完，计入 `time`。`time` 远大于 `cpu` 的扫描，多半在等存储。
- 等上游数据、等下游腾出空间不计入 `time`。它们写在片段 `Profile` 行的 `blocked` 和汇总行的 `operator_blocked` 中。
- 汇总行的 `operator_active` 和 `operator_cpu` 是全部节点的合计。`task_wall_max` 是最慢一个 Task 的用时。

旧版本的 `time` 取各 Task 的最大值，也不含扫描等待。升级前后的 `time` 不能直接比较，要在新版本上重新取一次基线。

## 扫描等了什么

每个扫描节点多一行 `splitWait`，写明 FE 为什么没有立即给它分派数据。同一个扫描只显示一次，不按 Task 累加。下面的数字用来说明格式。

```text
splitWait={builds=600.000ms (finished), dynamicFilters=1000.000ms (timed out)}
dynamicFilter 3: awaited, wait=200.000ms (finished), atFirstWait=exact, final=exact, appliedTasks=3/3, rows=6000->20
dynamicFilter 4: awaited, wait=1000.000ms (timed out), atFirstWait=pending, final=range, appliedTasks=0/3, rows=0->0
```

- `builds` 是等连接的构建侧扫描把数据分派完，由 [`execution_policy`](../configuration/session-usage.md#execution_policy) 决定要不要等。
- `dynamicFilters` 是等动态过滤，最长等目录设置的 [`dynamic-filtering.wait-timeout`](../configuration/connector-keys.md#dynamic-filteringwait-timeout)。

两项从同一时刻起算，会重叠。上例中探测侧一共被推迟 1 秒，不是 1.6 秒。

括号里是等待怎样结束的。`none` 表示没有需要等的对象，`timed out` 表示等满了上限，`stopped` 表示查询或这次扫描先结束了，`unknown` 表示缺少判断依据。

每个动态过滤各占一行。

| 字段 | 含义 |
|---|---|
| `awaited` | 首批数据等过它。其他取值说明没等的原因。`not a target` 是连接器不能按这一列减少读取，`build needs this scan` 是构建侧要先用到这个扫描，`no wait` 是等待上限为 0 |
| `atFirstWait` | 首批数据的等待结束时，它是什么状态 |
| `final` | 查询结束时的状态。等待超时后才到的过滤仍会写在这里 |
| `appliedTasks`、`rows` | 有几个 Task 用它过滤过数据，过滤前后各多少行。有 BE 没报统计时显示 `applied=unavailable` |

状态 `exact` 是精确的键集合，`range` 是范围，`empty` 是没有任何键能匹配，`unconstrained` 是过滤已经完成但不能限制这一列，`unavailable` 是没有生成过滤，`pending` 是还没到。

`final=exact` 而 `rows` 没有减少，常见的原因是过滤到得晚，数据已经读完。先看 `atFirstWait` 是不是 `pending`。

## 连接的累计成本

`EXPLAIN ANALYZE VERBOSE` 会在按成本选出的内连接上多给一行，写在 `Estimates` 前面。下面的数字用来说明格式。

```text
Reorder joins cost : {rows: 1500 (13.18kB), cpu: 27.03k, memory: 225B, network: 225B}
Estimates: {rows: 1500 (13.18kB), cpu: 13.40k, memory: 225B, network: 0B}
```

`Estimates` 只算连接自己。`Reorder joins cost` 把连接下面的全部节点也加进来，优化器用它比较不同的连接顺序。要知道为什么选中这个顺序，看累计成本。要知道哪一步贵，看各节点的 `Estimates`。两张表的连接也有这一行，因为左右方向和分布方式同样按成本选。

下面几种情况没有这一行。

- 外连接、半连接，以及只有不等条件的内连接。
- 连接下面有节点的成本是 `?`。
- [`join_reordering_strategy`](../configuration/session-usage.md#join_reordering_strategy) 不是 `AUTOMATIC`。

## 相关操作

[普通计划](explain.md) · [收集统计](analyze.md)
