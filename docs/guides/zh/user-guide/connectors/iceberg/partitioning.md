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

# 分区设计与变更

[操作与版本](README.md) · [元数据表](metadata-tables.md) · [文件整理](maintenance.md)

## 选择变换

在 `WITH (partitioning = ARRAY[...])` 中逐项描述如何从源列生成分区。查询仍使用原始列。优先选择经常用于筛选的列，检查每个分区的文件数和大小，再决定是否增加维数。

| 声明片段 | 适合的输入 | 如何理解 |
|---|---|---|
| `'region'` | 地区等类别 | 保留源值。取值太多可能产生许多小文件 |
| `'year(ts)'`、`'month(ts)'`、`'day(ts)'`、`'hour(ts)'` | 日期或时间戳 | 根据常用时间范围选择粒度。小时需要有日内时间的列 |
| `'bucket(id, 4)'` | 按高基数键等值筛选 | 按变换规则将键映射到桶。例中的 4 是桶数，不代表需要四个 BE |
| `'truncate(code, 3)'` | 具有公共前缀的字符串 | 按前三个字符组织。选择宽度前检查前缀分布 |

## 改变新文件的分区

在可写 REST Catalog 的独占 Schema 中操作，将 `demo_shop` 换成自己的新名称。

```sql
CREATE TABLE lake.demo_shop.parts (
  id INTEGER, region VARCHAR, d DATE
) WITH (format_version = 3, partitioning = ARRAY['region']);
INSERT INTO lake.demo_shop.parts VALUES
  (1,'A',DATE '2024-02-01'), (2,'A',DATE '2024-02-02');
ALTER TABLE lake.demo_shop.parts
SET PROPERTIES partitioning = ARRAY['day(d)','bucket(id, 4)'];
INSERT INTO lake.demo_shop.parts VALUES (3,'A',DATE '2024-02-02');
SELECT spec_id, sum(record_count) AS records
FROM lake.demo_shop."parts$files"
WHERE content = 0 GROUP BY spec_id ORDER BY spec_id;
SELECT id FROM lake.demo_shop.parts WHERE d = DATE '2024-02-02' ORDER BY id;
```

变更时列出**完整的新分区规则**。没有重写的旧文件仍按 region 组织，新文件才按日期和桶组织。两个规格下的数据文件分别记录 2 行和 1 行。最后一条应同时读到旧文件里的 2 和新文件里的 3。

查看 `"parts$partitions"` 可对照各分区的 `record_count`、`file_count` 和 `total_size`。合并展示多种规格时，旧文件未使用的分区字段显示为 NULL。删除文件也可能改变可见行数，统计真实查询结果时另用 `count(*)`。仅需清理本例时运行下面的语句。

```sql
DROP TABLE lake.demo_shop.parts;
```

## 写入和维护限制

- 正在追加时改变默认分区规则可能引起提交冲突。先确认当前定义和本次发布状态，再按[写入冲突处理](lake-publication.md#冲突与重新准备)决定是否重试。
- `void` 可以出现在已有分区定义中。实测 `ARRAY['id','void(p)']` 的整数列可以追加。只按 `ARRAY['void(region)']` 为字符串列分区时，建表成功，后续追加失败。移除分区维度时请直接给出仍需使用的完整列表。
- 变更规则不合并历史规格。`optimize` 能按当前规则重写符合条件的数据文件。执行后重新按 `spec_id` 查看，核对还有哪些旧文件。没有通用的规格修复或等价合并命令。
- 不提供 `partition-stats-blob` 生成和查询加速选项。诊断时分开核对元数据表、计划和实际扫描量，不能从分区定义推断已跳过多少文件。

## 核对 void 分区

已有表包含 `void` 时，把写入能力和定义展示分开验证。下面是一个已知失败的最小输入。仅在可丢弃的独占 REST Schema 内单独试验，不要用于普通写入教程。把 `demo_shop` 换成本次的新名字，先确认没有同名表。失败后继续按下面的只读步骤核对。

```sql
CREATE TABLE lake.demo_shop.t (id INTEGER, region VARCHAR)
WITH (format_version=3, partitioning=ARRAY['void(region)']);
SHOW CREATE TABLE lake.demo_shop.t;
```

建表成功。当前 [SHOW CREATE TABLE](../../sql-statements/show-create-table.md) 输出含格式和版本，但省略这个分区项。核对 REST 加载表返回的 metadata，用 `default-spec-id` 选择 `partition-specs` 中相同 `spec-id` 的项。本例有一个字段，`transform` 为 `void`，`source-id` 对应 region。请勿分享包含凭据和实际存储位置的完整响应。

```sql
INSERT INTO lake.demo_shop.t VALUES (1,'A'),(2,'B');
```

本版此处返回 `GENERIC_USER_ERROR`，本次发布结果标记为 `KnownUncommitted`。不要把所有追加错误都当成未提交。先按[提交核验](lake-publication.md#发布结果与清理结果)确认实际状态，再读表。

```sql
SELECT * FROM lake.demo_shop."t$partitions";
SELECT id,region FROM lake.demo_shop.t ORDER BY id;
```

在上述空表上，两次检查均为零行。确认属于本次演练且没有未决发布后，再执行 `DROP TABLE lake.demo_shop.t` 并清理独占 Schema。另按[异常对照中的停机观察](../../administration/lifecycle.md#退出码是-0还需要看什么)检查最终超时标记、退出和监听释放。追加结果和进程退出是两项独立观察。

参见[按版本对照订单删除与分区变更](changes.md#同一笔删除在三个版本上有什么不同)。
