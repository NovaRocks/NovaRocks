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

# 同样读 15 个分片，第一层 Join 留下多少行

[案例与实测环境](README.md)

如果扫描量相同，下一步看大表经过每个 Join 后还剩多少行。先在可手算的两张表上认清构建侧，再沿相同的计划标记读 [SSB SF1 Q2.1](ssb.md)。

## 四行连接四行

```sql
CREATE TABLE sales (k INTEGER,v INTEGER);
CREATE TABLE sales_copy (k INTEGER,v INTEGER);
INSERT INTO sales VALUES (1,10),(2,20),(2,21),(3,30);
INSERT INTO sales_copy VALUES (1,100),(2,200),(2,201),(4,400);
SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k ORDER BY l.k,l.v,r.v;
EXPLAIN (TYPE DISTRIBUTED) SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k ORDER BY l.k,l.v,r.v;
EXPLAIN ANALYZE SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k ORDER BY l.k,l.v,r.v;
```

键 1 贡献一行。键 2 在两边各出现两次，产生 `(20,200)`、`(20,201)`、`(21,200)`、`(21,201)` 四对金额。3、4 都没有匹配，总计五行。观察本次树的节选。

```text
3:HASH JOIN (BROADCAST, INNER, eq: [l.k = r.k])
  4:SCAN …sales (alias=l)
  5:BROADCAST EXCHANGE
6:SCAN …sales_copy (alias=r)
```

结合分析计划中 `PORT 1 [v2{r.k}…` 与 Exchange 来源，r 是这次构建侧。r 扫出 4 行，三个任务合计接收 12 行。l 输入有 4 行，`RuntimeFilterApply` 从 4 留下 3，Join 估算 4.32 行，实际 5 行。接收副本不增加业务结果。调换写法或更新统计后重新查端口，不能靠 SQL 左右位置指定构建端。

```sql
DROP TABLE sales_copy;
DROP TABLE sales;
```

## 在一组快照上还原大表路径

按 [SSB 的前五节](ssb.md)部署，在独占 namespace 注册只读表。保留 `SHOW STATS`、原始快照和预期 TSV。打开同一个能传递会话响应头的连接，先看默认值，每一轮依次执行下列三步。只跑 [q2.1.sql](../../../../../tests/sql/correctness/ssb/sql/q2.1.sql)，下文的 Q 表示用文件中从 `select` 开始的完整查询替换，包括排序。

1. 运行 Q 并核对 [280 行预期](../../../../../tests/sql/correctness/ssb/result/q2.1.result)。首行收入 667692830，年份 1992，品牌 MFGR#121。首行只能用于辨认结果集。
2. 运行 `EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT' Q`，顺着 `lineorder` 往上找每层的 `PORT 1`、对应 `SCAN` 和 Exchange。
3. 运行 `EXPLAIN ANALYZE Q`。按键和树的位置匹配 `stats={rows=…}` 和 `act={rows=…}`。保留查询 ID，不能把两个请求的计划 ID 当成一个。

```sql
SHOW SESSION LIKE 'novarocks_cbo_max_reorder_node_use_exhaustive';
-- 完成第一轮后才执行以下两句
SET SESSION novarocks_cbo_max_reorder_node_use_exhaustive = 3;
SHOW SESSION LIKE 'novarocks_cbo_max_reorder_node_use_exhaustive';
-- 完成第二轮后复原，再做第三轮
RESET SESSION novarocks_cbo_max_reorder_node_use_exhaustive;
SHOW SESSION LIKE 'novarocks_cbo_max_reorder_node_use_exhaustive';
```

本次 `SHOW SESSION` 当前值依次 4、3、4，默认值始终为 4。REST 注册前后的元数据位置一致。未做新的统计收集，`TABLE STATS` 指出行数来自 `IcebergManifest`，置信度为 `Exact`。表总行数精确不代表 WHERE 选择率精确。用 `SHOW STATS FOR part` 核对列的不同值数、空值率和上下界，缺项记未知。即使知道不同值数，也推不出单个分类出现的频率和跨表相关性。

| 表 | 快照 | 总行数 | 扫描估计 → 实际 | 接收侧合计 |
| --- | --- | ---: | ---: | ---: |
| lineorder | 8526506148028478191 | 6,001,171 | 4,374,854 → 6,001,171 | 探测输入 |
| part | 3952534025560919393 | 200,000 | 45,000 → 7,883 | 23,649 |
| supplier | 4074322315666617822 | 2,000 | 450 → 378 | 1,134 |
| dates | 2216240776962686806 | 2,556 | 2,300 → 2,556 | 7,668 |

## 比较哪一步先缩小输入

三轮都是三个 `HASH JOIN (BROADCAST, INNER)`。下表从内到外列出构建端的键，行数为该 Join 输出，估计四舍五入。

| 次序 | 第一层估计 → 实际 | 第二层估计 → 实际 | 第三层估计 → 实际 |
| --- | --- | --- | --- |
| 默认与复原 | d_datekey 4,182,840 → 6,001,171 | p_partkey 945,669 → 236,816 | s_suppkey 212,775 → 44,575 |
| 阈值 3 | p_partkey 989,080 → 236,816 | s_suppkey 222,543 → 44,575 | d_datekey 212,775 → 44,575 |

日期维没有额外条件。先连日期，第二层仍要探测全部 6,001,171 行。先连商品，`p_category = 'MFGR#12'` 的筛选先体现到事实行上，再连 `s_region = 'AMERICA'` 的供应商，最后只需为 44,575 行补年份。按年份、品牌聚合后都是 280 行。实际读量按[扫描检查](scan-layout.md)核对，三轮考虑和展开均 15 个文件，读 15 个分片和 15 个行组，整文件和行组跳过均为零。

| 重排阈值 | 原查询客户端 ms | 另一次 Planning ms | 另一次 Execution s |
| --- | ---: | ---: | ---: |
| 4 | 5,819.11 | 54.2 | 5.94 |
| 3 | 2,294.79 | 35.8 | 3.07 |
| 复原 4 | 6,205.50 | 41.9 | 5.92 |

这里用 HTTP 完整取页，与 SSB 页包含 JVM 启动的计时分开。事实表下游工作量的变化能解释差异方向。没有分离构建哈希表耗时、缓存和并发噪声，不能把秒数全部归给某一项。若新版本两次树形相同，记录重排没改变计划，接着检查分发、键频和每个任务的行数。不要把本次的 3 当作集群配置建议。

确认会话已复原，再按 [SSB 第六节](ssb.md)撤销注册，保留共享文件。
