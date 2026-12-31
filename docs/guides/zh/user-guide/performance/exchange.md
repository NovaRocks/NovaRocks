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

# 交换两端都变慢，怎样找到拖延的位置

[案例与实测环境](README.md)

在[两表 Join](join-order.md)上单独制造两种等待。每个键两端都只出现一次，无需先制造倾斜。对一条哈希交换边，分别让探测端晚提供一个键，让接收端拿到匹配行后慢处理一秒。`sleep` 占用执行资源，只在下面四行的隔离示例中使用。

本页使用 `b3d03aafe9` 的 dev 构建（优化级别 1，保留行号表）。本机 1 个 FE 和 3 个 BE 各用独立进程。下文记录单次运行，客户端通过 HTTP 取完全部结果页。

## 建立基线

```sql
CREATE TABLE sales (k INTEGER,v INTEGER);
CREATE TABLE sales_copy (k INTEGER,v INTEGER);
INSERT INTO sales VALUES (1,10),(2,20),(3,30),(4,40);
INSERT INTO sales_copy VALUES (1,100),(2,200),(3,300),(4,400);
SELECT snapshot_id FROM "sales$refs" WHERE name='main';
SELECT snapshot_id FROM "sales_copy$refs" WHERE name='main';
```

本次两表 main 快照分别为 6345259951751012814、607537747904024965。试验结束前不再写表。每轮执行原句一次，再在 `WITH SESSION` 前加 `EXPLAIN ANALYZE` 重跑一次。三组查询都用语句级的[连接分布策略](../configuration/session-usage.md#join_distribution_type)固定按键分区。两个等待参数起初都为零。

```sql
WITH SESSION join_distribution_type = 'PARTITIONED'
SELECT l.k,l.v,r.v
FROM (SELECT IF(v=10,IF(sleep(0),k,-1),k) AS k,v FROM sales) l
JOIN sales_copy r ON l.k=r.k
WHERE IF(l.v+r.v=110,sleep(0),true)
ORDER BY l.k,l.v,r.v;
```

## 移动一秒等待

第一组只改生成连接键时的参数。`sleep(1)` 返回 true，键 1 仍为 1。第二组从基线出发，只改同时依赖两侧金额的过滤条件。两个条件各自只命中第一行。

```sql
WITH SESSION join_distribution_type = 'PARTITIONED'
SELECT l.k,l.v,r.v
FROM (SELECT IF(v=10,IF(sleep(1),k,-1),k) AS k,v FROM sales) l
JOIN sales_copy r ON l.k=r.k
WHERE IF(l.v+r.v=110,sleep(0),true)
ORDER BY l.k,l.v,r.v;

WITH SESSION join_distribution_type = 'PARTITIONED'
SELECT l.k,l.v,r.v
FROM (SELECT IF(v=10,IF(sleep(0),k,-1),k) AS k,v FROM sales) l
JOIN sales_copy r ON l.k=r.k
WHERE IF(l.v+r.v=110,sleep(1),true)
ORDER BY l.k,l.v,r.v;
```

最后重跑基线。四次原查询应依次给出相同的 `(1,10,100)`、`(2,20,200)`、`(3,30,300)`、`(4,40,400)`。如果调整后行数、投影、排序或分发改变，先查差异。

## 沿一条边看两端

本轮 `EDGE GRAPH` 和分析计划摘录省略了类型、哈希空间标识和估计值。

```text
f2  PROJECT (node=1) … builtin.scalar/sleep … → PROJECT (node=3)
edge0  f2 → f1 n0  hash(k)
f1  HASH EXCHANGE (EXCHANGE ID: 0) → HASH JOIN (PARTITIONED, INNER)
f1  FILTER (node=3) … builtin.scalar/sleep … → PROJECT
edge2  f1 → f0  singleton
f0  SORT
```

先核位置。第一个调用生成哈希键，必须在发送前求值。第二个依赖两端列，在接收并匹配后求值。若把两个调用都放进同一个 WHERE，要重新核对它们是否都留在 f1 的 FILTER。仅看 SQL 文本会把下游停顿误认为上游供给变慢。

| 本次采集点 | 四轮一致的行数 | 如何配对 |
| --- | --- | --- |
| f2，stage 3 的 Task 5、6、7 | 4 / 0 / 0 | `ExchangeSink (id=0) (plan_node_id=3)`，`id` 是接收方的 `EXCHANGE ID`，不是 stage 号。Task 5 发布 3 个单元、4 行，不能把单元数当行数 |
| f3，stage 4 的 Task 8、9、10 | 4 / 0 / 0 | 另一条 edge1 送入 f1 n1，构建输入 |
| f1，stage 2 的 Task 2、3、4 | 2 / 1 / 1 | 两个 HASH EXCHANGE 的 `act.rows` 各 4，连接和过滤各留 4，三个任务向根发布共 4 |
| f0，根片段 | 4 | 单接收端取齐并排序，业务行数按原查询和顶端 Rows 核对 |

按源投影、目的节点和 `ExchangeOutput` 的发送算子核对，stage 与 fragment 编号不可直接划等号。`RowsPublished` 是发布计数，不能代替到达时刻、字节数或对端处理完成。

| 等待放在哪里 | 客户端 ms | Planning ms | Execution | 片段 Profile 中突出的 active |
| --- | ---: | ---: | ---: | --- |
| 两端均 0 | 77.06 | 22.8 | 39.2 ms | 汇总显示 0 |
| f2 生成键 | 1,089.37 | 33.0 | 1.05 s | f2 为 1,010,000,000 ns |
| f1 过滤 | 1,076.76 | 22.2 | 1.05 s | f1 为 1,010,000,000 ns |
| 两端恢复 0 | 72.51 | 20.2 | 40.6 ms | 汇总显示 0 |

等待被记进对应片段的算子活动时间，不能当作 CPU 用时。四轮 `exchange_wait`、`exchange_process`、`network` 都显示 0.000 ms。可以定位本次加时发生的片段，无法据此量出这条边具体等了多久。复原后另一次分析仍有波动。

## 真实查询该补哪些读数

- 上游先查扫描、过滤与发布量，再查取不到输入的 `source_wait` 和构建依赖。下游忙时，发送端还可能因为输出已满而出现 `sink_wait`。计数为零或缺失时，保留该疑点。
- `exchange_wait` 汇总接收等待，`exchange_process` 汇总接收处理，`network` 看传输计时。不同并行任务的区间会重叠。不要把它们相加当墙钟时间，也不能用等待单项判网络故障。结合[节点身份](../administration/cluster.md)和[资源压力](../administration/resources.md)，按同一查询、Task 和时间窗补取两端主机 CPU、网卡吞吐、重传及连接异常。本例同机，无法检验跨机网络。
- 若只有客户端慢，另查[结果分页](../clients/pages.md)的请求间隔与末页。内部 Exchange 的发布和 FE 向客户端送完响应是两个观察点。怀疑大键时再做[键频对照](skew.md)。

```sql
DROP TABLE sales_copy;
DROP TABLE sales;
```
