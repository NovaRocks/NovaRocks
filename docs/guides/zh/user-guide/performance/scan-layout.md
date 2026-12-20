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

# 只返回两行，为什么要打开三个文件

[案例与实测环境](README.md)

2 月 29 日只要编号 2、3 两笔订单。把同一批订单分三次写入，改变每批里的编号组合，看哪些工作能省掉。3 月 1 日故意再放一笔编号 2 的大额订单，便于发现漏掉的日期条件。

## 写入两个布局

```sql
CREATE TABLE sales(d DATE,id INTEGER,amount INTEGER) WITH (partitioning=ARRAY['d']);
INSERT INTO sales VALUES
  (DATE '2024-02-29',0,0),
  (DATE '2024-02-29',1,10),
  (DATE '2024-02-29',2,20),
  (DATE '2024-02-29',3,30);
INSERT INTO sales VALUES
  (DATE '2024-02-29',4,40),
  (DATE '2024-02-29',5,50),
  (DATE '2024-02-29',6,60),
  (DATE '2024-02-29',7,70);
INSERT INTO sales VALUES
  (DATE '2024-02-29',8,80),
  (DATE '2024-02-29',9,90),
  (DATE '2024-02-29',10,100),
  (DATE '2024-02-29',NULL,0);
INSERT INTO sales VALUES
  (DATE '2024-03-01',2,999);
CREATE TABLE sales_copy(d DATE,id INTEGER,amount INTEGER) WITH (partitioning=ARRAY['d']);
INSERT INTO sales_copy VALUES
  (DATE '2024-02-29',0,0),
  (DATE '2024-02-29',3,30),
  (DATE '2024-02-29',6,60),
  (DATE '2024-02-29',9,90);
INSERT INTO sales_copy VALUES
  (DATE '2024-02-29',1,10),
  (DATE '2024-02-29',4,40),
  (DATE '2024-02-29',7,70),
  (DATE '2024-02-29',10,100);
INSERT INTO sales_copy VALUES
  (DATE '2024-02-29',2,20),
  (DATE '2024-02-29',5,50),
  (DATE '2024-02-29',8,80),
  (DATE '2024-02-29',NULL,0);
INSERT INTO sales_copy VALUES
  (DATE '2024-03-01',2,999);
```

## 先验明布局

```sql
SELECT snapshot_id FROM "sales$refs" WHERE name='main';
SELECT file_path,record_count,lower_bounds,upper_bounds FROM "sales$files" WHERE content=0;
SELECT snapshot_id FROM "sales_copy$refs" WHERE name='main';
SELECT file_path,record_count,lower_bounds,upper_bounds FROM "sales_copy$files" WHERE content=0;
```

在[元数据表](../connectors/iceberg/metadata-tables.md)中按路径记录文件。这里的 `lower_bounds`、`upper_bounds` 按列核对第二列 `id`，它们描述整个文件。另取每个路径对应的 Parquet 页脚。有只读权限时可下载到独占临时目录，用下面的 Python 逐文件检查，参数传入对应的本地路径，查完删除自己的副本。

```python
import sys
import pyarrow.parquet as pq

for path in sys.argv[1:]:
    f = pq.ParquetFile(path)
    i = f.schema.names.index("id")
    for j in range(f.num_row_groups):
        group = f.metadata.row_group(j)
        s = group.column(i).statistics
        print(path, j, group.num_rows, s and s.min, s and s.max, s and s.null_count)
```

这次每表 13 行、4 个文件，每文件一个行组，文件界和行组界一致。下表按范围排列，括号内为 NULL 数。

| 表与 main 快照 | 2 月 29 日三个四行组 | 3 月 1 日一行组 |
| --- | --- | --- |
| sales，199398315449459758 | 0–3 (0)、4–7 (0)、8–10 (1) | 2–2 (0) |
| sales_copy，20122294877675654 | 0–9 (0)、1–10 (0)、2–8 (1) | 2–2 (0) |

自己的快照号会变。若写入任务把一批拆成多个文件，按实际边界重算候选数。缺上下界或页脚统计时不能假定范围分离。无法读页脚时只能报告文件界和下方行组计数。

## 比较相同范围

```sql
SELECT id,amount FROM sales
WHERE d=DATE '2024-02-29' AND id BETWEEN 2 AND 3 ORDER BY id;
EXPLAIN ANALYZE SELECT id,amount FROM sales
WHERE d=DATE '2024-02-29' AND id BETWEEN 2 AND 3 ORDER BY id;
SELECT id,amount FROM sales_copy
WHERE d=DATE '2024-02-29' AND id BETWEEN 2 AND 3 ORDER BY id;
EXPLAIN ANALYZE SELECT id,amount FROM sales_copy
WHERE d=DATE '2024-02-29' AND id BETWEEN 2 AND 3 ORDER BY id;
SELECT id,amount FROM sales
WHERE d=DATE '2024-02-29' AND id>=2 AND id<=3 ORDER BY id;
EXPLAIN ANALYZE SELECT id,amount FROM sales
WHERE d=DATE '2024-02-29' AND id>=2 AND id<=3 ORDER BY id;
```

三次都只返回 `(2,20)`、`(3,30)`。比较包含两端，NULL 不满足条件，金额 999 被日期排除。第三次仍读第一份快照。复跑时查两次 `$refs`，并发换了快照就重做。

| 布局和条件 | 考虑 / 整文件跳过 / 展开 | 分片发出 / 读 | 行组读 / 跳过 | 客户端 ms | Planning / Execution ms |
| --- | --- | --- | --- | --- | --- |
| 分离，BETWEEN | 1 / 0 / 1 | 1 / 1 | 1 / 0 | 47.19 | 14.9 / 28.8 |
| 交叠，BETWEEN | 3 / 0 / 3 | 3 / 3 | 3 / 0 | 42.61 | 16.6 / 31.4 |
| 分离，两个不等式 | 1 / 0 / 1 | 1 / 1 | 1 / 0 | 48.77 | 17.3 / 33.0 |

1. 日期分区排除 3 月的文件。剩下的三个文件里，分离布局只有一个与 [2,3] 相交。交叠布局里连没有 2 和 3 的第二批也不能按界排除。
2. 从 `CoordinatorSplitAssignmentMetrics` 看 `ConnectorFilesConsidered`、`ConnectorWholeFilesPruned` 和 `ConnectorFilesExpanded`。进入这组计数时已经只剩 1 或 3 个文件。整文件跳过为零与上一步相容，不能把它解释为全表 4 个文件都读过。这里一文件一分片，`ConnectorSplitsEmitted`、`ConnectorSplitsRead` 及行组数互相印证。多个分片共用文件时另核路径。
3. `ConnectorFileRowGroupsRead` 分别为 1、3、1，`ConnectorFileRowGroupsPruned` 都是 0。每个打开的文件只有一个候选行组。若有多个行组，检查组内范围是否仍交叠。
4. 找到计划的 `SCAN`、`connector-filter ... disposition=pruning-only` 和两个 `TruthOnly` 根。元数据只排除不可能匹配的范围，扫描还要按行核对日期与两端条件，实际输出 `act={rows=2,...}`。这里 `RUNTIME FILTER ATTACHMENTS []`，没有 Join 构建端产生的运行时过滤。连接场景要另看过滤到达时间和应用前后的行数。

这次少读了两个行组，客户端单次耗时反而略长。先核统计、实际布局和缓存，再决定是否值得改写以后批次的取值范围。把查询切回 `sales` 即可撤销布局对照。两种谓词在固定快照上读量相同，没有理由为这个例子换写法。

## 清理

```sql
DROP TABLE sales_copy;
DROP TABLE sales;
```
