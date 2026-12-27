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

# 读懂执行计划与实际耗时

[按节点阅读同一条查询](walkthrough.md) · [怎样做单项对照](comparisons.md) · [SSB Q2.1](ssb.md)

[用户手册](../README.md) · [SQL 语句](../sql-statements/README.md) · [SSB SF1 对照实验](ssb.md)

先在两张小表上验证结果，再把同样的读法应用到星型查询。示例使用[第一张 Iceberg 表](../getting-started/first-iceberg-table.md)中的可写 `lake`，通过 FE 的 Trino CLI 逐条执行。按[部署教程](../deployment/README.md)扩到三个 BE 时，确保每个角色都已安装该 Catalog 和访问凭据。

## 按现象选案例

- [只返回两行，为什么要打开三个文件](scan-layout.md)
- [同样读 15 个分片，第一层 Join 留下多少行](join-order.md)
- [连接键有热点，还是只有一个任务在读文件](skew.md)
- [交换两端都变慢，怎样找到拖延的位置](exchange.md)
- [同一个 Join 为什么只在低限额下失败](join-memory.md)
- [六个文件整理成两个，点查为什么反而更慢](small-files.md)

## 共用实验条件

以下案例的观测基于 `788d6ab9c4` 的 dev 构建（优化级别 1，关闭调试信息）。macOS arm64 主机有 10 个逻辑 CPU 和 24 GiB 内存。1 个 FE、3 个 BE 各用独立进程和目录，共享主机，也与本机 Docker 中的 Iceberg REST 和 MinIO 竞争资源。Docker 报告 10 CPU、约 15.6 GiB，供容器共用。各进程的内存上限不等于预留内存。

除非另有说明，沿用默认会话、默认写入统计和关闭的本地文件缓存，未额外执行 `ANALYZE`，未清操作系统或对象存储的缓存。按文中顺序运行，不另做预热。每组先取普通 SQL 的结果，再独立执行 `EXPLAIN ANALYZE`。客户端毫秒数用单调时钟从发送原 SQL 的 HTTP POST 前计到取完并解析最后一页，不含启动客户端。Planning 和 Execution 属于后一次执行。两次读数不能相减求网络耗时。小样本用来对照工作量，测延迟分布请按[单项对照](comparisons.md)重复采样。

未限定表名的练习均从独占的空 Schema 开始。在有建表、写表和删除权限的测试 Catalog 中执行 `CREATE SCHEMA lake.perf_demo`，再用 `USE lake.perf_demo` 进入。名字已占用就另选。每案清掉自己的表，最后确认空库再执行 `DROP SCHEMA lake.perf_demo`。若写入结果未知先[核实发布](../connectors/iceberg/lake-publication.md)。

## 先核对数据

为自己创建一个新 schema。若 `plan_demo` 已存在，停止并在全部语句中换成新的名字。下面的清理只针对自己创建的对象。

```sql
CREATE SCHEMA lake.plan_demo;
CREATE TABLE lake.plan_demo.l (k INTEGER, v INTEGER);
CREATE TABLE lake.plan_demo.r (k INTEGER, v INTEGER);
INSERT INTO lake.plan_demo.l VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO lake.plan_demo.r VALUES (1, 100), (2, 200), (4, 400);
```

```sql
SELECT l.k, l.v, r.v
FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k
ORDER BY l.k;
SELECT count(*)
FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k;
```

| k | 左表 v | 右表 v |
|---|---:|---:|
| 1 | 10 | 100 |
| 2 | 20 | 200 |

左表的 3 和右表的 4 找不到对应项。第一条查询输出两行，第二条将两行合成一行，其中 `count(*)` 的值为 2。

## 读估算和统计信息

```sql
SHOW STATS FOR lake.plan_demo.l;
SHOW STATS FOR lake.plan_demo.r;
EXPLAIN SELECT count(*)
FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k;
```

`SHOW STATS` 逐列展示不同值数、空值比例、上下界等，表级行显示行数。左表有 3 行，`k` 的范围是 1 到 3。未知的统计项可能为空，不能当成零。普通 `EXPLAIN` 生成计划，不执行这条 SELECT。先找到两个 `SCAN`，再找 `HASH JOIN` 和局部、全局聚合。分片之间通过数据交换连接。计划可能因版本和统计信息改变。

在自己管理且允许更新统计信息的表上，可以前后比较下面两步。统计信息原本已齐全时，显示值可以相同。

```sql
ANALYZE lake.plan_demo.l;
SHOW STATS FOR lake.plan_demo.l;
```

## 核对实际执行

```sql
EXPLAIN ANALYZE SELECT count(*)
FROM lake.plan_demo.l l JOIN lake.plan_demo.r r ON l.k = r.k;
```

`EXPLAIN ANALYZE` 会真正执行查询。以下字段来自[同类测试](../../../../../tests/sql/correctness/optimizer/sql/explain_analyze_actuals.sql)的查询形状。

| 位置 | 读法 |
|---|---|
| 顶部 `Planning`、`Execution`、`Rows` | 分开看规划和执行时间。这里最终只输出一行，所以看到 `Rows: 1`。计数值 2 需从原查询取得。 |
| 节点下面的 `Estimates` | 这是[估算](../sql-statements/explain.md#估算行)。找第一次与实测明显偏离的位置，`?` 表示没有统计依据。 |
| `HASH JOIN` 下的 `act={rows=…}` | 本例两键匹配，Join 实测为 2。区分连接行数和最终行数。 |
| 聚合和交换 | 局部聚合先产生中间结果，再汇到全局聚合。节点计数可能汇集多个执行实例。最终行数看顶层输出，不能把各节点行数相加。 |
| `Profile`、`peak-mem` 和耗时 | 结合 Task 数、交换、等待和内存定位开销。并发工作有重叠，单个计时为零也不足以证明没做工作。 |

客户端的总时间还包括启动、网络、取完结果等。一次 `EXPLAIN ANALYZE` 的执行时间不能代替原查询多次运行的客户端时间。

## 判断扫描裁剪

```sql
SELECT sum(v) FROM lake.plan_demo.l WHERE k BETWEEN 1 AND 2;
EXPLAIN ANALYZE SELECT sum(v) FROM lake.plan_demo.l WHERE k BETWEEN 1 AND 2;
```

结果应为 30。看扫描条件，再对照下面的实际指标。

- `ConnectorManifestsSelected` 是要读的 Iceberg 清单份数，含删除清单。`ConnectorManifestsPrunedByStaticPredicate` 和 `ConnectorManifestsPrunedByDynamicFilter` 是按分区摘要跳过的份数，跳过的清单里的文件不再进入下面的文件计数。
- `ConnectorFilesConsidered` 和 `ConnectorWholeFilesPruned` 说明考虑了多少文件、排除了多少整文件。
- `ConnectorFileRowGroupsRead` 和 `ConnectorFileRowGroupsPruned` 说明在文件内读取和跳过的行组。
- `RuntimeFilterApply` 出现在连接场景时，比较过滤前后的行数。输出减少不等于少读了一个文件。

若三行落在同一文件、同一行组内，范围 1 到 2 与其上下界重叠。即使最后只留下两行，也可能读取一个行组、裁掉零个。比较条件改动前后，先固定快照、投影、节点、缓存和会话设置。

保留测试表时，可以继续[对照扫描、交换和时间](profile.md)，在独立会话中观察动态过滤开关，再回来清理。

## 清理与下一步

```sql
DROP TABLE lake.plan_demo.l;
DROP TABLE lake.plan_demo.r;
DROP SCHEMA lake.plan_demo;
```

在[SSB Q2.1](ssb.md)中继续观察多个 Join 的顺序。如果查询排队或终止后仍有开销，查[查询详情和外部写入](../administration/queries.md)。
