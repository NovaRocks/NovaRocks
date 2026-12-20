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

# 六个文件整理成两个，点查为什么反而更慢

[案例与实测环境](README.md)

先读[表维护的执行边界](../connectors/iceberg/maintenance.md#执行边界)。只在本节新建的表上操作。把两天相同的订单分六次写入，分别查整天和一个编号。重复订单是故意保留的，用来发现错误去重。

## 按天追加

```sql
CREATE TABLE sales (d DATE,id INTEGER,amount INTEGER) WITH (partitioning=ARRAY['d']);
INSERT INTO sales VALUES (DATE '2024-02-29',1,10),(DATE '2024-02-29',1,10),(DATE '2024-02-29',2,20);
INSERT INTO sales VALUES (DATE '2024-02-29',4,40),(DATE '2024-02-29',4,40),(DATE '2024-02-29',5,50);
INSERT INTO sales VALUES (DATE '2024-02-29',7,70),(DATE '2024-02-29',7,70),(DATE '2024-02-29',8,80);
INSERT INTO sales VALUES (DATE '2024-03-01',1,10),(DATE '2024-03-01',1,10),(DATE '2024-03-01',2,20);
INSERT INTO sales VALUES (DATE '2024-03-01',4,40),(DATE '2024-03-01',4,40),(DATE '2024-03-01',5,50);
INSERT INTO sales VALUES (DATE '2024-03-01',7,70),(DATE '2024-03-01',7,70),(DATE '2024-03-01',8,80);
```

## 记录当前快照的内容与工作量

整段按顺序运行，保存输出。整理后在同一连接按原样重做本节。

```sql
SELECT snapshot_id FROM "sales$refs" WHERE name='main';
SELECT file_path,record_count,file_size_in_bytes,lower_bounds,upper_bounds
FROM "sales$files" WHERE content=0 ORDER BY file_path;
SELECT count(*) FROM "sales$manifests";
SELECT d,id,amount,count(*) FROM sales GROUP BY d,id,amount ORDER BY 1,2,3;
SELECT sum(amount) FROM sales WHERE d=DATE '2024-02-29';
EXPLAIN ANALYZE SELECT sum(amount) FROM sales WHERE d=DATE '2024-02-29';
SELECT sum(amount) FROM sales WHERE d=DATE '2024-02-29' AND id=1;
EXPLAIN ANALYZE SELECT sum(amount) FROM sales WHERE d=DATE '2024-02-29' AND id=1;
```

每一天的编号 1、4、7 各两行，2、5、8 各一行，金额都是编号乘十。六组共九行、合计 390。两天的分组明细共十二行，保存所有列和重复数。第二个查询只计 2 月 29 日的编号 1，金额为 20。

## 先检查空选择，再整理

```sql
ALTER TABLE sales EXECUTE optimize(file_size_threshold => '1B');
SELECT snapshot_id FROM "sales$refs" WHERE name='main';
ALTER TABLE sales EXECUTE optimize(file_size_threshold => '1MB');
```

本轮每个文件都大于 1 B。第一次三项返回全零，耗时 22.16 ms，main 仍为 5870087925864164500。第二次耗时 198.56 ms，重写 6 个数据文件、移除 0 个删除文件、新增 2 个数据文件。现在重做上一节。注意门槛只控制选择条件，不是新文件的目标大小。

| main | 每个日期分区的文件 | 表总数据字节 | 清单数 |
| --- | --- | ---: | ---: |
| 5870087925864164500 | 3 × 1,228 B，各 3 行，id 范围 1–2、4–5、7–8 | 7,368 | 6 |
| 1853019896825637690 | 1 × 1,274 B，共 9 行，id 范围 1–8 | 2,548 | 7 |

将 `$files` 两份路径集合做差。旧六条全退出当前快照、新增两条，与过程计数吻合。按[页脚检查](scan-layout.md)核实每个路径一个行组。清单记录文件条目及状态，这次还多了一份，不能由文件变少推断规划更快。两次十二行明细逐列完全相同。将下面的数字替换为自己的旧快照号，重读同一明细，核实旧版本仍可见。

```sql
SELECT d,id,amount,count(*) FROM sales FOR VERSION AS OF 5870087925864164500 GROUP BY d,id,amount ORDER BY 1,2,3;
```

旧快照还能读到原来的六个文件。本次额外核过八个路径的实际字节和行组数。上表只算当时有效的数据文件，不能用两行差值估算已释放的桶空间。

## 决定是否继续整理

| 条件 | 结果 | 文件展开 / 分片读取 / 行组读取 | 客户端 ms | Planning / Execution ms |
| --- | ---: | --- | ---: | ---: |
| 整日前 | 390 | 3 / 3 / 3 | 42.77 | 13.9 / 29.2 |
| 整日后 | 390 | 1 / 1 / 1 | 44.59 | 22.3 / 33.5 |
| 编号 1 前 | 20 | 1 / 1 / 1 | 41.56 | 16.8 / 32.0 |
| 编号 1 后 | 20 | 1 / 1 / 1 | 57.36 | 23.8 / 31.6 |

四次整文件和行组跳过计数都是零。点查的 `ConnectorFilePageIndexRowsConsidered` 从 3 变 9，页面索引排除行数都是零。原来可按文件范围缩小到三行，合并后只能选中包含九行的文件。客户端变慢与这个变化同时出现，单次读数不足以排除规划、缓存和调度波动。

- 整日扫描确实少打开文件，但没有测出能抵消维护代价的延迟收益。只有这批数据时，先保留读数继续观察。
- 若上游持续高频小批追加，先评估合批对新数据可见时间的影响，控制新增文件。若旧分区反复出现大量打开开销，另选专用副本重复测量收益和重写成本。
- 比较历史布局可显式读旧快照。读历史不会撤销已提交的整理。需要从头复验时，在新表重放六批输入。核对完成后删除本轮专用表。

```sql
DROP TABLE sales;
```
