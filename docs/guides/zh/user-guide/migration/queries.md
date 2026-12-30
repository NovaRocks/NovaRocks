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

# 迁移查询时核对每一行

[按原名查差异](compatibility.md) · [执行小样本](results.md) · [函数和类型](expressions.md)

先取一笔会重复的订单、一笔包含 NULL 的订单，再取一个没有明细的分组。用原来的筛选、分组和排序分别运行两端查询。总行数相同也要查入选的是哪几行。这里以 [Trino 484 的 SELECT](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/select.md) 为源端依据，目标端按本版分析规则和查询用例判断。下列目标 SQL 不需要外部表。

## FROM、关联和列展开

| 原写法 | 在 NovaRocks 上怎么处理 | 容易丢失的结果 |
|---|---|---|
| `FROM UNNEST(ARRAY[1,2])` | 支持独立输入。用 `FROM UNNEST(ARRAY[1,2]) AS u(x)` 得到两行 | 空数组展开后没有行。要保留订单，用 [LEFT JOIN … ON TRUE](../functions/collections.md#按位置展开和保留空订单) |
| `UNNEST(a)`，a 是行数组 | 每个顶层字段占一列。原先的 `u.r.id` 改为 `UNNEST(a) AS u(id)` 后读 `u.id` | 需要完整 ROW 时用 `UNNEST(transform(a, e -> ROW(e))) AS u(r)`。先[复核存量视图](../connectors/iceberg/row-unnest-upgrade.md) |
| `UNNEST(m)`，m 是 MAP | 用 `UNNEST(m) AS u(k,v)` 依次取得键和值 | [和数组混用](../functions/collections.md#unnest)时，每个 MAP 占两列，一个条目只占一个位置。短 MAP 的键和值一起补 NULL。需要按键排序时写 ORDER BY |
| `UNNEST(a,b) WITH ORDINALITY` | 独立或关联调用都按最长输入展开，短输入补 NULL，末列为[从 1 开始的 BIGINT 序号](results.md#窗口与数组序号) | 每个父行重新编号。数组中的 NULL 有位置。LEFT JOIN 为零长度输入保留的行没有位置，序号为 NULL |
| `CROSS JOIN LATERAL (SELECT t.x AS y)` | 投影、过滤和连接中的左列引用可直接使用，也支持 [LEFT JOIN LATERAL](../sql-statements/join.md#lateral-子查询) | 聚合、DISTINCT、ORDER BY 和 LIMIT 可用，部分 LEFT JOIN 形状除外。读取左列的子查询含窗口函数或集合运算时报 `NOT_SUPPORTED`。先排名，再用普通 JOIN 连接 |
| `NEAREST` | 不支持。可以先按匹配条件连接候选，再按左行唯一标识分区，按离边界最近的方向排序取 `row_number() = 1` | 保留无匹配行时用 LEFT JOIN，候选条件放在 ON 中。并列时需要业务认可的决胜规则。重复左行缺少唯一标识时不要按业务键合并 |
| `row_expression.* AS (a,b)` | 可直接[展开 ROW](../sql-statements/select.md#把-row-展开成列)，每个顶层字段占一列 | 核对别名大小写、字段位置和空父值。要求小写时写 `AS ("a","b")` |

旧查询和存储视图若依赖多段限定名只取最后一段，请显式改用真实别名。例如 `SELECT fake.t.* FROM (VALUES 7) t(x)` 现在报 `TABLE_NOT_FOUND`。写成 `SELECT t.* FROM (VALUES 7) t(x)` 仍返回 7。引号内的点属于名称本身。同一层中 `p.t.*` 既能指向关系又能指向 ROW 列时，给关系换一个明确的别名消除歧义。

标量子查询返回多行时报 `SUBQUERY_MULTIPLE_ROWS`（28），请检查相关条件和匹配记录。展开后 ORDER BY 或 GROUP BY 序号越界时报 `INVALID_COLUMN_REFERENCE`（63）。使用[隐藏不可访问列](../configuration/session-usage.md#隐藏不可访问列)时，星号的别名数量和序号按实际可见列计算。

按名称排除输入列用 [TABLE(exclude_columns(...))](../functions/table.md#用哪种方式改变行数)。它改变列集合，不会合并重复的订单。

## ANY、SOME 和 ALL

Trino 484 支持[量词比较](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/comparison.md#quantified-comparison-predicates-all-any-and-some)。目标端不支持 `ANY`、`SOME`、`ALL` 这种比较语法。对非相关单列的 `= ANY`、`= SOME`，可改为[显式投影一列的 IN](results.md#量词与空值)。对范围比较先核实空集和 NULL。

| 子查询返回的 x | `2 > ALL` | `2 > max(x)` | `2 > ANY` | `2 > min(x)` |
|---|---|---|---|---|
| 空集 | true | NULL | false | NULL |
| 1、NULL | NULL | true | true | true |
| 3、NULL | false | false | NULL | false |
| 1、3 | false | false | true | true |

只要有一个反例，ALL 即为 false。没有反例但存在未知比较，则结果为 NULL。min 和 max 会忽略 NULL，无法区分这些情况。对固定左值 2、同一个非相关整数集合，可用下面的计数检验 `2 > ALL`。

```sql
SELECT CASE WHEN count(*) = 0 THEN true
            WHEN count_if(x >= 2) > 0 THEN false
            WHEN count(x) < count(*) THEN CAST(NULL AS BOOLEAN)
            ELSE true END AS above_all
FROM (VALUES 1,NULL) t(x);
```

结果为 NULL。在末尾加 `WHERE FALSE` 再运行，应得 true。若左值本身可空，还须在空集之后判断左值为 NULL。相关子查询必须为每个外层输入计算自己的集合。

## GROUP BY、多级汇总和转列

[`GROUP BY AUTO`](../sql-statements/query-forms.md#让分组键跟随输出列) 可单独使用。它与其他分组元素混用时，或不含聚合的输出中有标量子查询时，目标返回 `NOT_SUPPORTED`，改为在普通 GROUP BY 中列出各键，标量子查询先放进派生表。普通列、`()`、[GROUPING SETS、ROLLUP 和 CUBE](../sql-statements/query-forms.md#按商品地区和全表汇总)可以混写，`GROUP BY DISTINCT` 也可以直接使用。集合数量上限固定为 2048，目标没有 `max_grouping_sets` 会话属性。

`GROUP BY region, ROLLUP(item)` 产生两层结果，每一层都保留 region。

```sql
SELECT region,item,sum(n) AS units,grouping(item) AS subtotal
FROM (VALUES ('A','x',2),('A','y',3),('B','x',4)) t(region,item,n)
GROUP BY region, ROLLUP(item)
ORDER BY region, item NULLS LAST;
```

应有五行。A 的明细是 2、3，小计 5。B 的明细和小计都是 4。小计行的 subtotal 为 1，没有全表总计。若多个分组组合展开后相同，先确定原来是否保留重复的小计。加上 DISTINCT 会改变输出。

[PIVOT](../sql-statements/query-forms.md#把取值转成列)支持元组取值、多个聚合、逐聚合的 FILTER，以及 GROUPING SETS、ROLLUP 和 CUBE。聚合内的相关 EXISTS 返回 `NOT_SUPPORTED`，可以改写为 PIVOT 输入子查询中的连接。列名和空值规则与 Trino 484 相同，没有别名的列以取值文本命名，例如 `'x'`。

## 窗口、分页和集合

| 原写法 | 迁移判断和验证 |
|---|---|
| `sum(n) FILTER (WHERE ...) OVER (...)` | 两端共同限制。普通聚合可以用 FILTER。保留明细时改用 [sum(CASE WHEN ... THEN n END) OVER](results.md#窗口与数组序号)。所有行都不满足时检查 NULL |
| `COUNT(DISTINCT id) OVER (...)` | [484 的窗口用例](https://github.com/trinodb/trino/blob/484/core/trino-main/src/test/java/io/trino/sql/query/TestWindow.java#L284-L314)包含 DISTINCT 聚合。保留原分区、排序和帧即可计算[累计与滚动人数](../functions/window-frame.md#累计与滚动去重计数)。`COUNT_IF(DISTINCT p) OVER (...)` 只在帧内存在 TRUE 时返回 1，否则返回 0。其他聚合按函数核对 |
| `OFFSET … FETCH FIRST n ROWS ONLY` | 可以直接使用，数量的默认值和错误与源端一致。两端升降序默认都是 NULLS LAST |
| `FETCH FIRST n ROWS WITH TIES` | 可以直接使用。并列按本层全部排序键判断，追加唯一键会拆开并列行。先跳过 OFFSET，再确定边界 |
| `UNION ALL`、`CORRESPONDING` | 按位置对齐的 UNION ALL 保留重复。目标拒绝 CORRESPONDING，先显式投影同名列并对齐次序、类型与列名 |

例如 id 依次是 1、1、2，计数范围为当前行和前一行时，期望的不同 id 数为 1、1、2。若将整个分区的去重计数 2 连回，每一行都会得到 2。第一行已经错误。这里应保留原来的两行滑动帧。

## 不能用少取几行代替的操作

- `TABLESAMPLE BERNOULLI` 可以直接使用。在 WITH 里抽样并多次引用时，Trino 按引用各抽一次，这里各处共用同一批行，依赖独立样本的语句要把抽样写到每个引用后面，见[随机抽取一部分行](../sql-statements/select.md#随机抽取一部分行)。
- `TABLESAMPLE SYSTEM` 按 Iceberg 数据段抽样，只用于单张基表。用在 JOIN、聚合、VALUES 或 WITH 引用上返回 `NOT_SUPPORTED`，Trino 对这些关系可能直接返回全部行。段的切法也与 Trino 不同，两端的样本不会相同。要在两端评估同一批样本，可先在源端物化样本并固定快照。需要每次重新抽样的统计任务应保留原抽样步骤。
- `MATCH_RECOGNIZE` 支持依次排列的变量，每个匹配返回一行，见[按先后顺序找出几行](../sql-statements/query-forms.md#按先后顺序找出几行)。量词、多选、逐行输出、其他跳转和导航函数返回 `NOT_SUPPORTED`。单个 lag 能查看前一行，无法一般性地还原可变长度匹配，依赖它们时先在原系统产出带匹配标识的结果，再验证下游。
