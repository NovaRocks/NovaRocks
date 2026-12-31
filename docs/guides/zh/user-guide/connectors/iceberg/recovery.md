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

# 误删后，核对旧版本并恢复数据

[Iceberg](README.md) · [历史查询](time-travel.md) · [分支和标签](branches-and-tags.md) · [提交状态未明](lake-publication.md#不确定提交)

值班时先暂停相关写入、引用变更、过期与回收。保留原查询 ID、身份、完整快照号、时间及其时区。确认是否在同一目录、表 UUID、存储位置和分支上观察到缺行。行过滤、掩码和读错分支也会改变看到的数据。**没有证据表明数据被删时，先不要补写。**

下面只在[文件整理练习](lifecycle.md#让一个分区产生两份文件)创建的独占 V3 表上模拟一次误删。完成整理，保留 a、b、c，暂不清理。全文替换 `demo_archive`，准备可暂存建表的 REST Catalog 和空闲的新表名。需要有权读取原始行、修改测试分支和创建副本。确保没有其他操作。

## Glue 提交失答

先暂停重复提交。保存目标账号、库表名、表 UUID、原版本号和本次候选元数据路径。读取 Glue 当前指针并检查同一张表的 Iceberg 元数据日志。当前指针或后继版本日志包含本次独占文件，可以确认提交。CTAS 也可由首次生成的表 UUID 确认。仅有相同数据、快照号或表名不能证明归属。

日志可能已经裁剪，表也可能被重建。核实失败时保留未决写集和候选文件。明确冲突的候选文件由后续孤儿回收处理。发布后的历史文件删除失败可留下残余文件，切勿据此重放写入。

## 先确认要回到哪一刻

```sql
SHOW CREATE TABLE lake.demo_archive.sales;
SELECT name, type, snapshot_id FROM lake.demo_archive."sales$refs" ORDER BY name;
SELECT made_current_at, snapshot_id, is_current_ancestor
FROM lake.demo_archive."sales$history" ORDER BY made_current_at;
SELECT snapshot_id, parent_id, operation, committed_at
FROM lake.demo_archive."sales$snapshots" ORDER BY committed_at;
```

核实标签 before_change 仍指向 **a**，main 为整理后的 **c**，其父快照 **b** 为追加订单 5 的版本。先从授权的目录记录核对表 UUID 和各版本列定义。历史查询按当时的列名和类型读取，不能默认等于当前定义。

- 只有故障时间时，先把发生地时区换算为 UTC 并保留毫秒。按[时间查询](time-travel.md#按编号时间或名字查)选择当时已成为当前版本的最近一项。不要用屏幕显示的秒数区分同一秒内的多次提交。
- 有多个分支时，逐个核对引用和父链，不能把 main 的时间线当作其他分支的写入历史。回到业务记录确认要恢复的行和后续应保留的修改。使用已核对的完整 BIGINT 快照号读取，不靠编号大小排序。

## 只在分支中模拟误删

```sql
CREATE BRANCH repair_test IN TABLE lake.demo_archive.sales;
SELECT name, type, snapshot_id FROM lake.demo_archive."sales$refs" ORDER BY name;
```

确认 repair_test 是本次新建的 BRANCH、指向 c，且 main、标签未动。任何不符即停。不要把下面的写入目标改成标签，请遵循[标签保护与并发限制](branches-and-tags.md#标签保护与并发限制)。

```sql
DELETE FROM lake.demo_archive.sales @repair_test WHERE id=2;
SELECT name, type, snapshot_id FROM lake.demo_archive."sales$refs" ORDER BY name;
SELECT id, amount, region FROM lake.demo_archive.sales FOR VERSION AS OF 'repair_test' ORDER BY id;
SELECT id, amount, region FROM lake.demo_archive.sales FOR VERSION AS OF 'before_change' ORDER BY id;
SELECT id, amount, region FROM lake.demo_archive.sales ORDER BY id;
```

| 读取对象 | 订单号 | 合计 |
|---|---|---:|
| repair_test | 1、3、4、5 | 15.40 |
| before_change | 1、2、3、4 | 20.00 |
| main | 1、2、3、4、5 | 22.00 |

分支和标签恰好都是四行。直接拿标签覆盖会丢掉订单 5。记录分支的新快照 d，重查快照表验证 d 的父快照是 c，其他两个引用未移动。

## 回读并复制五行

将以下所有 302 换成 c 的完整编号。先读回，再复制到独立表，最后核对三个列的名称、类型、顺序、每笔金额和分区值。

```sql
SELECT id, amount, region FROM lake.demo_archive.sales FOR VERSION AS OF 302 ORDER BY id;
CREATE TABLE lake.demo_archive.sales_recovered
WITH (format_version=3, partitioning=ARRAY['region']) AS
SELECT id, amount, region FROM lake.demo_archive.sales FOR VERSION AS OF 302;
SHOW CREATE TABLE lake.demo_archive.sales_recovered;
SELECT id, amount, region FROM lake.demo_archive.sales_recovered ORDER BY id;
SELECT count(*), sum(amount) FROM lake.demo_archive.sales_recovered;
SELECT name, type, snapshot_id FROM lake.demo_archive."sales$refs" ORDER BY name;
```

两次逐行结果应为 (1,12.30,A)、(2,6.60,A)、(3,0.01,B)、(4,1.09,B)、(5,2.00,A)，合计 22.00。列类型为 INTEGER、DECIMAL(9,2)、VARCHAR。新表有自己的 UUID、位置和快照。原表引用仍为 main → c、before_change → a、repair_test → d。复制前后任何一项不符，保留两张表和请求证据，暂停切换。

## 能否切换

- **只查历史**不会移动引用。**复制**只保存所选的行和显式创建的定义。权限、列注释、旧快照和行标识等需分别确认。复制也不能把已升级的原表[恢复成旧格式](format-versions.md#版本升级)。
- **切换**前核对恢复点以后合法的新增和更正，按业务顺序补齐并再次对账。使用实际读写身份验证新对象权限、视图依赖、写入和增量消费基线。旧表的消费位点不可直接套用。另行安排应用切换，保留旧表和回切条件，参见[迁移核对](../../migration/cutover.md)。
- **原表回滚**会影响所有从 main 读取的用户。上面的演练只有 repair_test 被误删，main 上的数据正确，无需移动 main。

## 在原表切换快照

仅当希望整张表回到某个版本，且已核对其后所有合法变更时，才在可写 REST 基表上执行。先停止相关写入和清理，记下原 main、标签、保留参数及表 UUID。确认当前列与历史文件的字段 ID、类型、缺省值及名称映射兼容。先用业务身份核对历史行，再选择一次切换。操作不会恢复已过期的快照或丢失的数据文件。

例如，表 orders 的旧根 A 有一行 `(id, amount) = (7, 120)`。替表生成了另一个根 B，当前定义为 `id, remark`，新列 remark 可空且没有默认值。下例把 A 的编号写成 302，操作前请换成实际编号。

```sql
SHOW CREATE TABLE lake.sales.orders;
SELECT name, snapshot_id, min_snapshots_to_keep, max_snapshot_age_in_ms
FROM lake.sales."orders$refs";
SELECT snapshot_id, parent_id FROM lake.sales."orders$snapshots";
SELECT id, amount FROM lake.sales.orders FOR VERSION AS OF 302;
```

两种[回滚入口](procedures.md#rollback_to_snapshot)任选其一。下面用表过程切回 A。

```sql
ALTER TABLE lake.sales.orders EXECUTE rollback_to_snapshot(snapshot_id => 302);
SELECT id, remark FROM lake.sales.orders;
SELECT id, amount FROM lake.sales.orders FOR VERSION AS OF 302;
SELECT made_current_at, snapshot_id, is_current_ancestor
FROM lake.sales."orders$history" ORDER BY made_current_at;
SELECT * FROM lake.sales."orders$refs";
```

普通读使用当前定义，得到 `(7, NULL)`。历史读仍得到 `(7, 120)`。历史记录依次为 A、B、A，B 不在当前祖先链上，保留期间仍可按编号读取。再次指定 A 不增加切换记录。随后写入沿用当前定义，下一次追加以 A 为父快照。重新核对下游增量消费位置和物化视图依赖。

同时改变 main 的保留参数而不改变快照号时，后提交的一方可能覆盖另一方的设置。请错开这两项操作，并在完成后重查 `$refs`。若提交失答，先查表 UUID、历史、引用及元数据日志。仅看当前指向 A 无法确认是谁提交的，切勿直接重放。

## 历史不足时停在哪里

| 观察 | 处理 |
|---|---|
| 标签不再指向 a，或表名相同但 UUID 变了 | 暂停清理，保存新旧指向和受影响读者。找回原表身份和准确快照后再回读 |
| 需要的快照已经过期 | 不能靠重建同名引用或取时间相邻的版本找回数据。交目录管理员核实备份、上游原始记录和可重放范围 |
| 快照仍在，读取清单或文件失败 | 保存错误、路径和访问身份，区分权限拒绝、路径异常和文件真实缺失。交存储管理员检查版本和备份。不要启动孤儿清理 |
| 数据可读，但缺少后续变更历史 | 可以保留隔离副本。暂停切换，与业务方核实缺口，不能声称恢复到故障前全部状态 |

## 结束演练

仅在本次实验对象上执行。保留副本供排查时跳过清理。正式恢复不得照此删除原表。

```sql
DROP TABLE lake.demo_archive.sales_recovered;
DROP BRANCH repair_test IN TABLE lake.demo_archive.sales;
SELECT name, type, snapshot_id FROM lake.demo_archive."sales$refs" ORDER BY name;
```

最后确认只剩 main 和 before_change，按[清理练习](lifecycle.md#清理练习)移除本次测试标签、表和空 Schema。
