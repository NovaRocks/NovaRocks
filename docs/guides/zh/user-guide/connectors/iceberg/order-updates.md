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

# 订单更新、重复记录和提交中断

[Iceberg](README.md) · [按快照读事件](table-changes.md) · [MERGE 参考](../../sql-statements/merge-into.md) · [核实提交](lake-publication.md#不确定提交)

订单 7 的应付总额从 60 改到 70，来源却给出两条完全一样的通知。本次处理的是**订单当前金额**，上游已确认同一版本的两次通知指向同一笔订单。若两行各代表一笔收款，直接去重会丢钱。先问清业务含义，再选择写法。

本例接续[来源表 S 的独立演练](table-changes.md#先定表和窗口)。换成自己新建的 `demo_sync`。只有本次作业向目标表 T 写入，操作期间禁止其他提交和历史清理。同步用户获准读 S 的原始变更，能读写无行过滤、无列掩码的 T。另用报表身份核对 T 的变更读取。两者都需要各自的[原始事件权限](table-changes.md)，授权不足时停在读权限核对。

## 先区分三个问题

| 问题 | 依据 |
|---|---|
| 同一业务键应保留什么 | 查订单版本、业务序号和冲突规则。相同时间有不同金额时，缺乏稳定的先后依据就停下来，不按文件顺序或任意一行取胜 |
| 一个 MERGE 会不会报重复 | 取决于是否匹配已有目标行及分支条件。见[四组反例](#哪些重复会触发错误)。业务键不会自动变成唯一键 |
| 中断后能否重试 | 核实原批次和提交。即使再写一次看起来金额不变，也可能产生新快照、重复下游事件或覆盖更新的值 |

INSERT 适合明确的新记录。只改已有行时可用 UPDATE，需要按键处理新旧数据时考虑 MERGE，后两者可写 V2 主分支或 V3 表。整批删除再插入会产生两次独立提交，第二次失败时第一步已生效。做删除前先查[权限与行过滤](../../sql-statements/delete.md#按两种身份核对三笔订单)。

## 先验证报表能读纯追加

作业记录中把来源快照记为 s0、s1、s2，目标快照记为 b、t0、t1。它们分别来自两张表，不能混用。先用 SQL 建立目标基线。

```sql
CREATE TABLE lake.demo_sync.target_orders (id BIGINT, amount BIGINT, batch_id VARCHAR)
WITH (format_version=3);
INSERT INTO lake.demo_sync.target_orders VALUES (9,90,'opening');
SELECT snapshot_id FROM lake.demo_sync."target_orders$refs" WHERE name='main';
INSERT INTO lake.demo_sync.target_orders VALUES (7,60,'initial'),(8,80,'initial');
SELECT snapshot_id FROM lake.demo_sync."target_orders$refs" WHERE name='main';
SELECT id, amount, batch_id, "_file" FROM lake.demo_sync.target_orders ORDER BY id;
```

两次读到的 main 分别为 **b、t0**。合计 230。要复现部分文件更新，先确认 7、8 在同一个文件中。若恰好分到两个文件，下面的金额对账仍适用，但不能预设一定出现删除向量。

报表用户把下面的 201、202 分别换为 b、t0。

```sql
SELECT id, amount, _change_type
FROM TABLE(lake.system.table_changes('demo_sync','target_orders',BIGINT '201',BIGINT '202'))
ORDER BY id;
```

应得到 (7,60,insert)、(8,80,insert)。只有在报表已经处理了此前基线、此次两行和全部结果页后，才把报表位点记为 t0。

## 冻结来源批次并更新

同步作业只处理 S 的 **(s0,s1]**。虽然 S 当前已经到 s2，后续删除尚不属于本批。保留[原始事件与次数](table-changes.md#一次插入两条事件)和来源表 UUID，在作业记录中将批号 `sync_7_a` 关联至这个窗口。下文的 101、96 必须替换为同一张 S 的真实 s0、s1。

```sql
SELECT id, amount, _change_type AS kind, _change_version_id AS source_snapshot,
       _change_ordinal AS event_no, count(*) AS copies
FROM TABLE(lake.system.table_changes('demo_sync','source_orders',BIGINT '101',BIGINT '96'))
GROUP BY id, amount, _change_type, _change_version_id, _change_ordinal;
```

取完所有页，应只有一组 (7,70,insert,s1,0,2)。这个版本可独立查询 `table_changes`，直接把这段查询放在 CTAS 或 INSERT 的来源中会报 `FUNCTION_NOT_FOUND`。先由获授权的客户端保存并核对完整结果，再单独写入只有同步作业可读写的批次表。不要把原始明细暴露给报表账号。

下面用这一组值示范。将 `96` 换成刚读出的 `source_snapshot`，核实是 s1。若行值、组数或次数与预期不符，到此停止。真实作业应传递本次实际读取的值，并保留每组的次数。

```sql
CREATE TABLE lake.demo_sync.batch_a (
  id BIGINT, amount BIGINT, kind VARCHAR, source_snapshot BIGINT, event_no BIGINT, copies BIGINT
) WITH (format_version=3);
INSERT INTO lake.demo_sync.batch_a VALUES (7,70,'insert',BIGINT '96',0,2);
SELECT * FROM lake.demo_sync.batch_a;
SELECT id, count(*) FROM lake.demo_sync.target_orders GROUP BY id ORDER BY id;
```

回读批次表应仍只有一组 (7,70,insert,s1,0,2)。第二个查询按 7、8、9 各返回 1。若同键有多组、金额不符、删除事件混入、键为空或目标键重复，在此停止。保留副本中两次通知的计数，仅用核对过的那一组更新一次。这里的合并条件只适用于上文约定的通知，不能套用到任意流水。

```sql
MERGE INTO lake.demo_sync.target_orders t
USING lake.demo_sync.batch_a s
ON t.id=s.id
WHEN MATCHED THEN UPDATE SET amount=s.amount, batch_id='sync_7_a';
```

## 模拟提交后中断

收到成功终页后，保存原请求 ID 与结果，暂时**不更新来源位点**，另开连接模拟重启。先读回 T。

```sql
SELECT id, amount, batch_id FROM lake.demo_sync.target_orders ORDER BY id;
SELECT count(*), sum(amount) FROM lake.demo_sync.target_orders;
SELECT name, snapshot_id FROM lake.demo_sync."target_orders$refs" WHERE name='main';
SELECT snapshot_id, parent_id, operation FROM lake.demo_sync."target_orders$snapshots";
SELECT content, file_format, record_count FROM lake.demo_sync."target_orders$files";
```

目标结果应为 (7,70,sync_7_a)、(8,80,initial)、(9,90,opening)，三行合计 240。唯一新提交 t1 的父快照应为 t0。订单 7、8 所在文件只更新一行时，检查 `content=1` 的 [Puffin 删除向量](deletion-vectors.md)，旧文件物理行数不等于仍可见的行数。

- 在唯一写入者、批号未复用、原请求已确认成功且提交和行值都能对上的前提下，作业只补记 S 的位点为 s1。下一批从 s1 之后继续，不能再做一次 MERGE。
- 真实故障若只有超时、取消、相同金额或最新快照，先保留原位点 s0 和请求证据，按[不确定提交](lake-publication.md#不确定提交)核对外部效果。不能归因就停止自动重放和清理。写 T 与保存 S 的位点之间没有跨语句原子保证。

## 再用报表身份续读

把 202、203 换成 t0、t1。在报表用户连接中执行。若没有新快照，不构造同端点窗口。

```sql
SELECT id, amount, _change_type, _change_version_id
FROM TABLE(lake.system.table_changes('demo_sync','target_orders',BIGINT '202',BIGINT '203'))
ORDER BY _change_ordinal, id;
```

本例若产生了删除向量，非 replace 快照含删除清单，预期 `NOT_SUPPORTED`。即便改为稍后追加，继承的清单也可能造成同样的拒绝。此时三个事实可以同时成立。

| 检查方 | 持久记录 | 接下来的动作 |
|---|---|---|
| 同步作业 | 已处理到 S 的 s1 | 保留已确认的进度 |
| 目标表 | T 已提交 t1 | 保留批次证据和文件，不重复写入 |
| 报表作业 | 只确认到 T 的 t0 | 暂停依赖此窗口的切换。找回可用事件来源，或独立对账并建立新的全量基线 |

若未产生删除清单，应按实际新增和移除的**整文件**行核对，未改变金额的行也可能随文件重写出现在事件中。完成报表处理与核对后才能记录 t1。

## 哪些重复会触发错误

这一节可单独做。准备另一个独占 REST Schema，选为默认目录。下列语句按顺序逐条执行，预期失败后先核实表状态再继续。对应[原生判重样本](../../../../../../tests/sql/correctness/iceberg-dml/sql/merge_multiple_matches.sql)。

```sql
CREATE TABLE dup_orders (id BIGINT, v VARCHAR) WITH (format_version=3);
INSERT INTO dup_orders VALUES (1,'a');

MERGE INTO dup_orders t
USING (SELECT 1 AS id, 'first' AS v, TRUE AS selected UNION ALL SELECT 1,'second',TRUE) s
ON t.id=s.id WHEN MATCHED AND s.selected THEN UPDATE SET v=s.v;
```

预期 `MERGE_TARGET_ROW_MULTIPLE_MATCHES`。用 `SELECT id,v FROM dup_orders ORDER BY id,v` 核实仍是 (1,a)。以下每次都按此查询回读。

```sql
MERGE INTO dup_orders t
USING (SELECT 1 AS id, 'first' AS v, TRUE AS selected UNION ALL SELECT 1,'second',FALSE) s
ON t.id=s.id WHEN MATCHED AND s.selected THEN UPDATE SET v=s.v;

MERGE INTO dup_orders t
USING (SELECT 1 AS id, 'first' AS v, FALSE AS selected
       UNION ALL SELECT 1,'second',CAST(NULL AS BOOLEAN)) s
ON t.id=s.id WHEN MATCHED AND s.selected THEN UPDATE SET v=s.v;
```

第一句成功，保留 (1,first)，由条件决定。第二句也会判重失败，目标仍是 (1,first)。两行都匹配了同一目标，且都没有选中动作，不能根据零次更新推断没有冲突。

```sql
MERGE INTO dup_orders t
USING (SELECT 2 AS id, 'x' AS v UNION ALL SELECT 2,'y') s
ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id,v) VALUES(s.id,s.v);
SELECT id,v FROM dup_orders ORDER BY id,v;
SELECT count(*), count(DISTINCT _row_id), count(DISTINCT id) FROM dup_orders;
```

订单 2 在匹配时不存在，两条新行都写入。预期 (1,first)、(2,x)、(2,y)，三行、三个不同的行 ID、两个业务键。

## 同一订单上的多次操作

接着上面的练习，订单 1 只有一行。以下两条来源都匹配它，分别走第一条和第二条 UPDATE。

```sql
MERGE INTO dup_orders t
USING (VALUES (1,'A','left'), (1,'B','right')) AS s(id,op,v)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET v=s.v
WHEN MATCHED AND s.op='B' THEN UPDATE SET v=s.v
WHEN MATCHED THEN DELETE;
SELECT id,v FROM dup_orders WHERE id=1 ORDER BY v;
```

返回计数 2，读到 (1,left) 和 (1,right)。两次赋值都以原行为基础，即使写入相同值也会留下两行。V3 为两份结果分别分配新行 ID。若应用要求每个订单只有一行，应在写入前按业务规则选出唯一来源。

下面每组都从订单 1 只有一行的状态开始。判重依据是**同一物理目标行和同一条 WHEN**。两次都未选动作也算重复。不同来源的先后顺序不决定结果。

| 两条来源分别选择 | 计数 | 订单 1 的结果 |
|---|---|---|
| 同一条 UPDATE | 语句失败 | 原行不变 |
| 不同的 UPDATE | 2 | 两份更新值 |
| 一条 DELETE 和一条 UPDATE | 2 | 一份更新值，沿用可继承的行 ID |
| 两条不同的 DELETE | 2 | 没有剩余行，原位置只删除一次 |
| UPDATE 和无动作 | 1 | 一份更新值 |
| 都无动作 | 语句失败 | 原行不变 |

## 清理演练对象

只在确认所有写入、保留核对结果、结束演练且无消费者需要这些快照后，分别删除自己创建的 `dup_orders`、`lake.demo_sync.batch_a`、`lake.demo_sync.target_orders` 和 `lake.demo_sync.source_orders`，再删除对应的空 Schema，撤回实验权限。提交未决或下游仍需追溯时保留对象。
