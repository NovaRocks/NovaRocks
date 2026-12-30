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

# 按快照读取增量事件

[Iceberg](README.md) · [表函数](../../functions/table.md) · [核对快照](snapshot-audit.md) · [消费事件并更新订单](order-updates.md)

**先审查原始数据的读取权限。** `lake.system.table_changes` 可能返回普通查询看不到的行和未掩码的值。只给确需原始数据的作业授权。函数的 EXECUTE 权以及终点表全部顶层列和四个事件列的 SELECT 权都要核实。只投影一列、在外层加 WHERE 或改成 `count(*)` 也不能降低授权要求。参见[按两位用户核对披露范围](../../security/access.md#订单之外还能看到什么)。

要查某一时点的订单，用[时间旅行](time-travel.md)。两次查询做差能看净变化。要保留期间发生过的两次插入和两次删除，用这个表函数，不能直接查询 `"表名$changes"` 替代。

可以直接用 CTAS 保存窗口，向已有表 INSERT，或先按业务键汇总再 MERGE。如何核对同一事件的次数、保存结果并安全重启，见[冻结来源批次](order-updates.md#冻结来源批次并更新)。

## 先定表和窗口

使用可写的 Iceberg REST Catalog `lake`，新建独占 Schema `demo_sync`，全文替换成自己的名字，包括函数的字符串参数。生产者执行写入，获准读取原始事件的作业身份单独取数。记录来源表 S 的 UUID 和位置，不允许其他写入或历史清理。以下 SQL 从连接到协调节点的客户端逐条执行。

```sql
CREATE SCHEMA lake.demo_sync;
CREATE TABLE lake.demo_sync.source_orders (id BIGINT, amount BIGINT)
WITH (format_version=2, format='PARQUET');
INSERT INTO lake.demo_sync.source_orders VALUES (0,0);
DELETE FROM lake.demo_sync.source_orders;
SELECT snapshot_id FROM lake.demo_sync."source_orders$refs" WHERE name='main';
```

最后一条给出本次起点 **s0**。哨兵行已移除，普通读取应为零行。删除仅用于准备这个全新副本，执行者不得带行过滤或列掩码。把快照号保存为完整 BIGINT，避免经浮点数转换后舍入。

```sql
INSERT INTO lake.demo_sync.source_orders VALUES (7,70),(7,70);
SELECT snapshot_id FROM lake.demo_sync."source_orders$refs" WHERE name='main';
DELETE FROM lake.demo_sync.source_orders;
SELECT snapshot_id FROM lake.demo_sync."source_orders$refs" WHERE name='main';
SELECT snapshot_id, parent_id, operation, committed_at
FROM lake.demo_sync."source_orders$snapshots";
SELECT count(*) FROM lake.demo_sync.source_orders;
```

两次查询 main 分别记为 **s1** 和 **s2**。检查 s2 的父快照是 s1，s1 的父快照是 s0，当前行数为 0。若写入结果不明，保留两端证据并先[核实提交](lake-publication.md#不确定提交)。

## 一次插入，两条事件

窗口为 **(起点, 终点]**，沿终点的父链回查，起点须为严格祖先。ID 大小没有时序含义。下文假设 s0、s1、s2 分别为 101、96、104，运行前用实际 ID 替换。参数可以按名指定，也可以依次传 Schema 名、表名、起点和终点。

```sql
SELECT id, amount, _change_type, _change_version_id, _change_timestamp, _change_ordinal
FROM TABLE(lake.system.table_changes(
  schema_name => 'demo_sync', table_name => 'source_orders',
  start_snapshot_id => BIGINT '101', end_snapshot_id => BIGINT '104'))
ORDER BY _change_ordinal, id;
```

结果含终点 Schema 的业务列，历史文件按字段 ID 对齐。若业务列与事件列重名，给整个关系的输出列依次起别名。这里将同一提交的重复行合并展示，原查询应返回四行。

| id | amount | _change_type | _change_version_id | _change_timestamp | _change_ordinal | 行数 |
|---|---|---|---|---|---|---|
| 7 | 70 | insert | 96 | s1 的 committed_at | 0 | 2 |
| 7 | 70 | delete | 104 | s2 的 committed_at | 1 | 2 |

事件类型表示新增或移除数据文件带来的行。版本 ID 为 BIGINT，时间为 `timestamp(3) with time zone`，记录提交时刻。序号是当前窗口内从 0 开始的 INTEGER，跳过 replace，同一次提交可有多个相同序号。**不能按 id 或序号去重**。缩短起点和终点之间的距离会改变序号的意义。没有 ORDER BY 时不假定返回顺序。

先只处理首个窗口 (s0, s1]。对账时保留原事件和重复次数。

```sql
SELECT id, amount, _change_type, _change_ordinal, count(*) AS copies
FROM TABLE(lake.system.table_changes('demo_sync','source_orders',BIGINT '101',BIGINT '96'))
GROUP BY id, amount, _change_type, _change_ordinal;
```

预期一组 (7,70,insert,0,2)。读到末页仍不能推进作业位点。先确认[目标批次确实提交](order-updates.md)，再把来源位点从 s0 记到 s1。下一批 (s1, s2] 的两条删除事件要另行处理。若要证明窗口里没有变化，必须确认完整读取成功，不能把失败当作空批。

## 哪些窗口必须停下来

| 观察 | 应采取的动作 |
|---|---|
| main 仍是上次处理的快照 | 不发同端点请求。同端点、端点丢失、起点不是严格祖先或中间历史已断会报 `INVALID_FUNCTION_ARGUMENT` |
| 只有 replace 提交 | 合法窗口，返回零行。用[更新一行后整理](snapshot-audit.md#先更新一行再执行整理)的整理前后 ID 单独查询，先确认确实新增了 replace 快照 |
| 历史数据文件加密、不是 Parquet 或无法读取 | 当前只处理可读取的未加密 Parquet 整文件事件。检查对象版本、生命周期和原始读取权限 |
| 非 replace 快照中含删除清单 | `NOT_SUPPORTED`。即便是继承的清单、当前存活删除文件为零，也可能拒绝。见[写入后的续读检查](../../migration/lake.md#写入后还能续读吗) |
| 作业身份未获授权 | 停止读取，按安全策略复核实际授权，不能用管理员查询成功代替 |

## 保存四条事件

下面用一个新的、仅同步作业可读写的目标表。把两个编号换成上文的 s0 和 s2。不要重复向同一个批次表追加这个窗口。

```sql
CREATE TABLE lake.demo_sync.order_events AS
SELECT * FROM TABLE(lake.system.table_changes(
  'demo_sync','source_orders',BIGINT '101',BIGINT '104'));

SELECT _change_type, _change_ordinal, typeof(_change_timestamp), count(*)
FROM lake.demo_sync.order_events
GROUP BY 1, 2, 3 ORDER BY 2;
```

CTAS 写入四行。两组各有两行，先 insert 后 delete。函数返回的事件时间是 `timestamp(3) with time zone`，Iceberg 目标列为可空的 `timestamp(6) with time zone`，表示同一时刻。`WITH NO DATA` 只保存定义，仍检查函数和列权限。对已有表执行 INSERT 或 MERGE 时按目标列类型写入。

表被原子替换后，旧快照可能仍可查询，新主分支从新的快照根开始。跨根窗口会失败。先用新根上的快照重建下游基线，再继续取增量。若遇到不支持的删除清单，先保留旧位点。即使能创建空表，也不能据此推断整个窗口可读。

验证用例还可对照[同一窗口的两端输入](../../../../../../tests/sql/correctness/trino-reference/sql/iceberg_table_changes_window.sql)。其中 96 和 104 之间插入了纯 replace 快照 103，(96,103] 为空，(101,104] 仍有四条事件。本文 SQL 独立造表，不依赖固定快照号。

记录失败时的表 UUID、原位点、目标端点、查询 ID 与错误，保留文件和快照。无法补齐历史时，另行核对全量基线与切换时刻。完成演练且无后续作业使用时，先删除本次创建的 `lake.demo_sync.order_events` 和 `lake.demo_sync.source_orders`，再删除专用的空 Schema。若继续更新订单，保留这些表。
