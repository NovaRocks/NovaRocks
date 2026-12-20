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

# 沿同一条查询读计划、统计与客户端结果

[准备两张表](README.md#先核对数据) · [单项对照](comparisons.md) · [SSB 连接顺序](ssb.md)

保留入门中的两张 Iceberg 表，暂不清理。本节比较的每条语句都用同一批数据。三行左表的键为 1、2、3，三行右表的键为 1、2、4，各键只出现一次。每个相等键贡献一行，3 和 4 无匹配。由此先写下答案，再检查优化器。

## 一个投影，三次独立请求

```sql
SELECT l.k, l.v, r.v
FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k
ORDER BY l.k;

EXPLAIN (TYPE DISTRIBUTED)
SELECT l.k, l.v, r.v
FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k
ORDER BY l.k;

EXPLAIN ANALYZE
SELECT l.k, l.v, r.v
FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k
ORDER BY l.k;
```

第一条应以整数列按下列顺序返回。第二条只解释计划。第三条重新执行并输出分析文本。保留各自的查询 ID，计划中显示的行数不能替代第一条的业务结果校验。

| l.k | l.v | r.v |
|---:|---:|---:|
| 1 | 10 | 100 |
| 2 | 20 | 200 |

### 从输入往回读

在本机 1 FE + 3 BE、每表一个小文件的实测中能看到以下路径。计划编号和缩进随展示方式变化。遇到跨片段边时，用发送和接收的片段及列对应，不能把文本中相邻的两个节点直接认作父子。

1. 两个 `SCAN` 分别查 l 和 r。`k IS NOT NULL` 来自等值内连接对空键的处理，不会过滤本例任何行。找 `connector-filter` 的处理方式。`pruning-only` 允许跳过不可能匹配的范围，仍要保证最终逐行条件成立。
2. r 侧出现 `BROADCAST EXCHANGE`。追踪该输入如何送到 `HASH JOIN (BROADCAST, INNER)`，连接条件是 `l.k = r.k`。广播成本还受接收任务数影响。构建侧非唯一时，每个匹配可能产生多行。
3. `PROJECT` 保留三列，`GATHER` 汇集多个输出，`SORT BY` 按 l.k 排序。改成 `count(*)` 后可能不读两列 v，也无需排序。那条计数查询适合验证匹配数，不能代替原查询比较耗时。
4. 在实际计划中找 `EDGE GRAPH`。`distribution=broadcast` 对应广播边，`singleton` 对应汇集到单个接收端。按 `ExchangeOutput` 的 stage、task、operator 找发送行，结合 `RowsPublished` 和接收方确认统计范围。

### 核对输入与输出

| 同一次运行的观察 | 可以得出的结论 | 还缺什么证据 |
|---|---|---|
| `TABLE STATS` 各给出 3 行 | 此时优化器使用的两张基表规模 | 多列相关性与过滤后的真实行数。`stats={rows=...}` 可以是小数 |
| `ConnectorFilesConsidered=2`、`ConnectorWholeFilesPruned=0` | FE 考虑两文件，未整文件排除 | 文件内部还可能跳过行组或页 |
| `ConnectorSplitsEmitted=2`、`ConnectorSplitsRead=2`、`ConnectorFileRowGroupsRead=2` | 本次发出、读取的分片数和读取的行组数 | 分片、文件和行组通常没有一一对应关系 |
| `RuntimeFilterApply: input_rows=3 output_rows=2` | 本次到达过滤位置的三行留下两行 | 不能据此宣称文件少读了三分之一 |
| `Rows: 2` | 该 SELECT 最终输出两行 | 不能从两行推断网络只传两行，或扫描只读两行 |

## 聚合、窗口与前两行

```sql
SELECT l.k, sum(l.v) AS total, row_number() OVER (ORDER BY l.k) AS rn
FROM lake.plan_demo.l l GROUP BY l.k ORDER BY l.k LIMIT 2;
EXPLAIN
SELECT l.k, sum(l.v) AS total, row_number() OVER (ORDER BY l.k) AS rn
FROM lake.plan_demo.l l GROUP BY l.k ORDER BY l.k LIMIT 2;
```

结果是 `(1,10,1)`、`(2,20,2)`。本例计划从 SCAN 经 GATHER 到 `HASH AGGREGATE (SINGLE)`，三组各一行。若出现 LOCAL 与 GLOBAL，两级分别处理局部状态和汇合后的最终结果。接下来按 k 排序，`WINDOW` 为各组编号，最外层 `TOP-N` 留下两行。窗口顺序影响行号，最外层顺序决定哪些行入选。计划里两处空值顺序可能不同，本例没有空键。迁移时应[显式写明 NULL 顺序](../migration/README.md)。

## 将客户端时间对回服务端

记录第一条查询发起 POST、首次收到数据、成功读完终页的单调时钟时间。用该 ID 读[管理详情和系统表](../administration/observations.md)。保留原单位，先比较各时间区间再解释差异。

| 现象 | 接着检查 |
|---|---|
| 到首行慢、`queuedTime` 长 | 同时刻的资源组名额和队列。等待属于原请求，另跑 EXPLAIN 不会重现这段排队 |
| 规划占比大 | 对照 `planning_time_ms`、Catalog 响应、统计读取和连接搜索规模。先固定快照与候选表 |
| 首行后仍需很久 | 页数和总大小、消费速度、FE 结果缓冲与重放、最终排序和写出等待 |
| 扫描或交换可疑 | 分开看 `processedInputPositions`、`physicalInputDataSize` 与 `internalNetworkInputDataSize`。它们分别是已处理的输入位置、物理输入字节和内部网络输入字节，不能相互替代 |
| 某个任务明显慢 | 比较同一算子在各任务的行数和阻塞。任务并行运行，累加任务时间可能大于客户端耗时。字段缺失或计时显示 0 时，回看工作量和采集条件 |

客户端耗时还可能包含建连、驱动初始化、编码和显示。`EXPLAIN ANALYZE` 中的 Planning 与 Execution 属于另一次请求。按[实际统计](profile.md)记录时间和范围，避免用两次请求的差值推算网络延迟。

### 一次完整的对照记录

本机 dev 构建下，第一条明细查询的同一 ID 在客户端、系统表和详情中均已结束。客户端从提交到首个数据页约 67 毫秒，到终页约 74 毫秒。系统表中排队为 0 毫秒，规划为 15 毫秒，详情的 elapsedTime 为 66 毫秒。这个差值只反映测量边界不同，不能精确分摊到网络或客户端。

两张表合计 6 行，最终返回 2 行。这次详情显示 `processedInputPositions=14`、`physicalInputDataSize=1772B`、`internalNetworkInputDataSize=1561B`。14 个输入位置包含执行过程中的输入，不能当作外部表的行数。两个字节数分别描述物理读取和内部传输，不能与 TSV 文件长度直接对等。文件编码、调度和实际分批变化后，应重新记录这些数值。
