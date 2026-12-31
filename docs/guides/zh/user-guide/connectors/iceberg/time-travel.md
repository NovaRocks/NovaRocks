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

# 查询历史快照与引用

[用实际编号和标签核对新增行](snapshot-audit.md) · [误删后在新表核对旧版本](recovery.md)

[操作与版本](README.md) · [分支和标签](branches-and-tags.md) · [快照保留](maintenance.md)

## 找到要读的版本

先完成[第一张表](../../getting-started/first-iceberg-table.md)的两次追加，保留表并替换下文的 `lake.demo_shop.sales`。第一批有两行合计 300，第二批追加一行后合计 600。

```sql
SELECT committed_at, snapshot_id, parent_id, operation
FROM lake.demo_shop."sales$snapshots" ORDER BY committed_at;
SELECT made_current_at, snapshot_id, is_current_ancestor
FROM lake.demo_shop."sales$history" ORDER BY made_current_at;
SELECT name, type, snapshot_id FROM lake.demo_shop."sales$refs" ORDER BY name;
```

`$snapshots` 给出可见的快照，`$history` 记录哪些快照曾成为当前版本，`$refs` 说明每个分支或标签指向哪里。多个分支同时写入时，按提交时间排序的最后一条不一定是 main。核对 `parent_id` 和引用名。

## 按编号、时间或名字查

下面是三种独立的写法。第一条把数字换成第一批的完整快照 ID，第二条把示例时间换成第一批成为当前版本的 UTC 时间。不要把 64 位 ID 经过浮点数或电子表格再复制。

```sql
SELECT count(*), sum(amount) FROM lake.demo_shop.sales FOR VERSION AS OF 1234567890123;
SELECT count(*), sum(amount) FROM lake.demo_shop.sales FOR TIMESTAMP AS OF TIMESTAMP '2026-05-01 12:34:56.000 UTC';
SELECT count(*), sum(amount) FROM lake.demo_shop.sales FOR VERSION AS OF 'main';
```

- 编号是数字字面量。使用第一批的编号得到 2 和 300。旧快照按该版本的列定义读取，不能用后来才增加的列筛选。
- 时间取主分支切换历史中不晚于指定时刻的最大时间。同一毫秒切换多次时，取日志中最先出现的那次。指定时间早于第一项会失败。要区分同毫秒内的不同快照，请直接使用快照 ID。
- 引用名使用字符串字面量。没有其他操作时，main 返回 3 和 600。后续提交可以推进分支。复核固定结果时记录实际编号，或在维护策略允许时创建标签。

## 用哪个时区

`DATE` 取会话时区当天开始的时刻。没有时区的 `TIMESTAMP` 也使用会话时区，遇到夏令时跳过的时间就按跳过的时长后移，重复的时间取较早的那个时刻。带时区的值按自身表示的时刻查询。

例如主分支在 2023 年 12 月 31 日的 15:59 和 16:01 UTC 切换了两次。下面第一条查询取 15:59 的快照。把会话改成 UTC 后，同一天的零点已经在两次切换之后。第二条查询无论在哪个会话都取 15:59 的快照。这里假定之后没有新的切换。

```sql
SET TIME ZONE 'Asia/Shanghai';
SELECT * FROM lake.demo_shop.sales FOR TIMESTAMP AS OF DATE '2024-01-01';
SELECT * FROM lake.demo_shop.sales FOR TIMESTAMP AS OF TIMESTAMP '2023-12-31 16:00:00 UTC';
SET TIME ZONE LOCAL;
```

也可以用 `FOR TIMESTAMP AS OF (CURRENT_TIMESTAMP - INTERVAL '1' HOUR)` 或通过 PREPARE 传入带类型的参数。每个时间表达式都必须能在不读表中行的情况下求值。NULL、等于语句开始时间的值以及未来时间都会失败。判断是否在过去时保留原精度，选择日志记录时再向下取到毫秒。

裸字符串和 Unix 毫秒整数会报 `TYPE_MISMATCH`。将字符串改写为带日期或时间类型的字面量。例如 Unix 毫秒值 `1704067200000` 可以写成 `TIMESTAMP '2024-01-01 00:00:00 UTC'`。快照 ID 仍用 `FOR VERSION AS OF`，带引号的数字按引用名查找。

## 对照两个引用

如果另有指向第一批的标签 `original`，可以将两个版本放在同一查询中。

```sql
SELECT 'original' AS ref_name, sum(amount) AS amount
FROM lake.demo_shop.sales FOR VERSION AS OF 'original'
UNION ALL
SELECT 'main', sum(amount) FROM lake.demo_shop.sales FOR VERSION AS OF 'main'
ORDER BY ref_name;
```

main 合计 600，original 合计 300。逐行对比可用[分支写入练习](changes.md)中的连接查询。仅有首次读写示例时，没有预建的 original 标签。

## 查不到旧版本时

先核对同一 Catalog、Schema 和表名下的引用及快照，再确认是否已经执行 `expire_snapshots`。保留参数用于过期处理，单凭快照年龄无法断言版本仍可读或已经消失。元数据仍在而文件无法读取时，先查存储权限、路径和实际对象。不要用孤儿文件清理来修复缺失文件。

需要按名称复查历史时仍应保存数值快照号，留意[并发替换分支的风险](branches-and-tags.md#标签保护与并发限制)。
