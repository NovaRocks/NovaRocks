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

# 连接键有热点，还是只有一个任务在读文件

[案例与实测环境](README.md)

沿用[四行连接](join-order.md)的等值键。让同一行同时带上均匀键 `k` 和热点键 `hot`，查询只换连接列。这样两批输入的文件、行数、行宽和维表完全相同。最后再固定热点列，单独改变分发方式。

本页使用 `b3d03aafe9` 的 dev 构建（优化级别 1，保留行号表）。本机 1 个 FE 和 3 个 BE 各用独立进程。下文记录单次运行，客户端通过 HTTP 取完全部结果页。

示例用[序列表函数](../functions/table.md#sequence-表函数)生成整数行。

## 确认输入

```sql
CREATE TABLE sales (id BIGINT, k BIGINT, hot BIGINT);
INSERT INTO sales SELECT x,(x-1)%1000+1,IF(x<=90000,1,(x-1)%1000+1) FROM TABLE(sequence(1,100000)) t(x);
CREATE TABLE parts (k BIGINT, v BIGINT);
INSERT INTO parts SELECT x,x FROM TABLE(sequence(1,1000)) t(x);
SELECT snapshot_id FROM "sales$refs" WHERE name='main';
SELECT snapshot_id FROM "parts$refs" WHERE name='main';
SELECT record_count FROM "sales$files" WHERE content=0;
SELECT record_count FROM "parts$files" WHERE content=0;
SELECT k,count(*) FROM sales GROUP BY k ORDER BY 2 DESC,1 LIMIT 2;
SELECT hot,count(*) FROM sales GROUP BY hot ORDER BY 2 DESC,1 LIMIT 2;
SELECT count(*),count(DISTINCT k) FROM parts;
```

本轮 sales 快照 843337140855658344，parts 快照 7817631688494559603，各一个文件，分别 100,000 和 1,000 行。`parts.k` 去重前后都为 1,000。每个 `k` 有 100 行。`hot` 前 90,000 行全为 1，剩下每个键出现 10 次，键 1 共 90,010 行。

## 隔离键频这个变量

两组查询都用 `WITH SESSION` 把本句的[连接分布策略](../configuration/session-usage.md#join_distribution_type)设为 `PARTITIONED`。先检查计划中有没有 `HASH JOIN (PARTITIONED, INNER)`，再确认两条 `distribution=hash` 边分别使用目标列和 `p.k`。只有这两项都符合预期，才能按哈希分区解释结果。

```sql
WITH SESSION join_distribution_type = 'PARTITIONED'
SELECT s.id,p.v FROM sales s JOIN parts p ON s.k=p.k;
EXPLAIN ANALYZE WITH SESSION join_distribution_type = 'PARTITIONED'
SELECT s.id,p.v FROM sales s JOIN parts p ON s.k=p.k;
WITH SESSION join_distribution_type = 'PARTITIONED'
SELECT s.id,p.v FROM sales s JOIN parts p ON s.hot=p.k;
EXPLAIN ANALYZE WITH SESSION join_distribution_type = 'PARTITIONED'
SELECT s.id,p.v FROM sales s JOIN parts p ON s.hot=p.k;
```

不依赖返回次序。客户端各取完 100,000 行，按 id 排序后逐行验证 id 从 1 到 100,000 且没有缺号或重复。均匀组的 v 应等于 `(id-1)%1000+1`。热点组前 90,000 个 v 应为 1，其余同均匀组。两组 id 总和都是 5,000,050,000，v 总和分别为 50,050,000 和 5,095,000。两批输入的键频不同，不能互相当作结果基准。

在 `EDGE GRAPH` 配对源片段和目的节点，找各 `ExchangeOutput` 的 stage、task 及 `RowsPublished`。下表数字按同一 stage 中的任务编号排列，复跑时任务编号和文件分配可变。

| 发布位置 | 均匀组 | 热点组 | 如何判读 |
| --- | --- | --- | --- |
| stage 3，事实表扫描后 | 100000 / 0 / 0 | 100000 / 0 / 0 | 只有一个文件，两组起点都集中 |
| stage 4，维表扫描后 | 1000 / 0 / 0 | 1000 / 0 / 0 | 键唯一，构建输入没放大 |
| stage 2，Join 后发往根 | 32100 / 34400 / 33500 | 3210 / 3440 / 93350 | 经过按键重分发，只有热点组重新集中 |

最后一行有一个独立校验。均匀组第三个任务处理 335 个键。若键 1 被分给它，热点组应处理 `90010 + 334 × 10 = 93350` 行，与实测相符。这里每个事实行恰好命中一个维表行，发送行才适合近似比较探测工作量。若有重复匹配或本地聚合，应再查每端输入、放大倍数和算子耗时。没有逐任务资料时只能确认键频，不能点名慢节点。

## 固定热点输入，恢复自动选择

```sql
SELECT s.id,p.v FROM sales s JOIN parts p ON s.hot=p.k;
EXPLAIN ANALYZE SELECT s.id,p.v FROM sales s JOIN parts p ON s.hot=p.k;
```

默认选 `BROADCAST`，小维表一次发出 1,000 行，三份合计接收 3,000 行。事实表不用再按 `hot` 分发，Join 后三个任务却发出 100000、0、0 行，扫描起点的不均保留到了输出。结果按前述规则逐行相同。三组最后都走 `singleton`，单个根接收所有行是计划要求。

| 分发与键 | 客户端 ms | Planning / Execution ms |
| --- | ---: | ---: |
| 分区 k | 514.03 | 18.4 / 281.4 |
| 分区 hot | 753.12 | 19.7 / 421.1 |
| 默认 hot | 641.87 | 28.0 / 363.7 |

广播要求每个接收端都能容纳构建表。本例广播后仍由一个任务处理全部探测行。单次耗时不能说明哪种策略更快。若只要总量，可以另验按键预聚合。当前要保留每个 id，直接合并同键明细会漏行。要回到分区对照，重跑带 `WITH SESSION` 的热点句即可，连接上没有持久改值。

## 清理

```sql
DROP TABLE parts;
DROP TABLE sales;
```
