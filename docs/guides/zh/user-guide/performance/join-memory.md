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

# 同一个 Join 为什么只在低限额下失败

[案例与实测环境](README.md)

先查[内存拒绝定位表](../administration/resources.md#按拒绝原因复核内存)，再在独占的 1 FE + 3 BE 上重做。这里采用[同机预算](../deployment/sizing.md)而非默认缓存设置。每个 BE 分配 512 MiB 文件缓存，正常单查询单节点上限 1 GiB。别在忙碌的共享集群制造内存压力。

示例用[序列表函数](../functions/table.md#sequence-表函数)生成整数行。

## 建立可核对的构建输入

沿用[两表等值 Join](join-order.md)，放大维表行数，保持每键唯一。

```sql
CREATE TABLE sales (k BIGINT,v BIGINT);
INSERT INTO sales SELECT x,x FROM TABLE(sequence(1,100000)) t(x);
CREATE TABLE parts (k BIGINT,v BIGINT);
INSERT INTO parts SELECT x,x FROM TABLE(sequence(1,50000)) t(x);
SELECT snapshot_id FROM "sales$refs" WHERE name='main';
SELECT snapshot_id FROM "parts$refs" WHERE name='main';
SELECT count(*),sum(p.v) FROM sales s JOIN parts p ON s.k=p.k;
EXPLAIN ANALYZE SELECT count(*),sum(p.v) FROM sales s JOIN parts p ON s.k=p.k;
```

本次 sales 和 parts 的快照分别为 9019670175553072984 和 182193424870729620。只匹配 1 到 50,000，因此 count 为 50,000，和为 `50000 × 50001 / 2 = 1250025000`。普通请求 185.80 ms，另一次 Planning 15.4 ms、Execution 131.0 ms。`HASH JOIN (PARTITIONED, INNER)` 的 `PORT 1` 含 `p.k`、`p.v`，沿 edge1 回溯到 f3。它把构建输入按键送往 Join。失败请求有自己的 ID，不能把这次成功计划的内存数字套给失败请求。

## 单独压低一条语句的上限

```sql
WITH SESSION query_max_memory_per_node='3MB'
SELECT count(*),sum(p.v) FROM sales s JOIN parts p ON s.k=p.k;
```

本次 88.91 ms 后收到包含下列内容的错误终页。每机实际分配批次可能不同。未触发时先查版本、构建、数据和实际分发，保留结果，勿通过耗尽宿主验证。

```text
EXCEEDED_LOCAL_MEMORY_LIMIT (131079)
Query exceeded per-node memory limit of 3MB
Allocated: 2.88MB, Delta: 137.93kB
Top Consumers: {Stage 4=2.62MB, Stage 2=182.26kB, Stage 3=68.12kB}
```

看清 per-node 字样、单位和新增请求。这里优先排查 Stage 4 的构建输入。分类清单和数字会舍入，不要求前三项之和等于已申请值。也不能由 Stage 4 占用多就断定哈希表本身占满了内存，读表、交换和建表算子有各自的时段。

## 恢复与对账

```sql
SELECT 1;
SHOW SESSION LIKE 'query_max_memory_per_node';
SELECT count(*),sum(p.v) FROM sales s JOIN parts p ON s.k=p.k;
```

`WITH SESSION` 只覆盖失败的那一句。下一次 `SELECT 1` 取到 1，`SHOW SESSION LIKE` 对隐藏项返回空集，不能从空集推断实际值。原查询未带覆盖重跑，171.73 ms 后返回 `(50000,1250025000)`。若此前另用了连接级覆盖，先恢复进入实验前的值，或者在原本无覆盖时执行 `RESET SESSION query_max_memory_per_node`。

1. 在[查询详情](../administration/observations.md)用失败终页的 id 查 `GET /v1/query/{id}`。本次 `20261219_165835_00008_s4rpa` 对应 `FAILED`、131079。翻到 `stages.stages[]` 的 .4，Task 8、9 完成，10 失败。用 `tasks[].nova.workerProcessId` 和同一时段的 `/novarocks/v1/workers` 比较，10 对应 demo-be1。若详情已裁剪或节点已替换，保留终页和原 UUID，不能按新进程倒推。
2. 恢复后逐 BE 取 `/metrics`。按 be1、be2、be3 排列，`novarocks_memory_pool_capacity_bytes` 都是 3,087,007,744 B，`pool_accounted_bytes` 分别为 11,116、8,216、11,116 B，分别等于对应的 `pool_residual_bytes`（后两项也带 `novarocks_memory_` 前缀）。这里只反映事后采样，不能还原越限瞬间。
3. 同时检查其他查询是否仍排队、池容量是否持续收缩及进程保护记录。轻量请求成功只证明还能服务请求。若实际业务允许先筛维表或减少携带列，复核匹配集合和总额。热点先查[逐任务分布](skew.md)。仅当输入合理且各节点还有余量时再评估部署预算，本例无需改部署。

```sql
DROP TABLE parts;
DROP TABLE sales;
```
