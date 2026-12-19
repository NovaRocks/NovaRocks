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

# 函数与运算符

[用户手册](../README.md) · [按名称查全部签名](index.md)

按输入和期望的结果选择函数。下面的查询只需要能执行 SQL 的[本地实例](../getting-started/README.md)，无需建表。

| 你的目标 | 选择 | 示例 |
|---|---|---|
| 每行增加一个值 | [标量函数](scalar.md) | [识别无效金额](scalar.md#区分转换失败和业务默认值)、[计算达成率](scalar.md#计算百分比并处理零分母)、[求月初](scalar.md#求整月的起止日期) |
| 每组返回一行 | [聚合函数](aggregate.md) | [比较两种平均值](aggregate.md#补零会改变平均值)、[只统计大额订单](aggregate.md#用-filter-单独筛选一项统计) |
| 保留每一行并查看上下文 | [窗口函数](window.md) | [累计金额](window.md#按交易顺序累计金额)、[比较并列名次](window.md#并列时怎样排名)、[每组取一笔](window.md#每个地区只取一笔) |
| 将一个数组展开为多行 | [表函数](#展开数组) | 一行订单展开为多行商品 |
| 比较或转换值 | [表达式和运算符](../sql-language/README.md) | 处理 NULL、类型转换和条件 |

想把几种函数放在同一条查询里，可以用[月度销售报表](../sql-statements/monthly-sales.md)练习转换文本金额、统计异常笔数和处理零目标。

## 按名称查签名

```sql
SHOW FUNCTIONS LIKE 'count';
```

结果里 `count` 有两行。看参数列区分空参数形式和接受一个值的形式，再核对返回类型。
在[签名索引](index.md#c)中，`T` 代表由实参确定的类型，`...` 表示可变长参数。索引来自当前源码的公开重载。连接其他版本时，以该服务的 `SHOW FUNCTIONS` 为准。

```sql
SELECT current_groups();
```

`current_groups()` 返回本次语句调用者的组名数组，未分配组时可得到空数组。它不接收用户名。执行下面这条反例会得到 `FUNCTION_NOT_FOUND`，即便同名函数确实存在。先比对参数个数和类型，再查版本。

```sql
SELECT current_groups(1);
```

## 展开数组

```sql
SHOW FUNCTIONS FROM system.builtin;
```

这里限定在 `system.builtin`，只列该范围的表函数。当前可查到 `unnest`。当前构建要求左侧提供输入关系，使用横向关联展开每行中的数组。单独写 `FROM UNNEST(ARRAY[42, 7])` 会得到 `NOT_SUPPORTED`。

```sql
SELECT item
FROM (VALUES (ARRAY[42, 7])) AS orders(items)
CROSS JOIN UNNEST(items) AS t(item)
ORDER BY item;
```

得到两行，依次是 7 和 42。标量函数 `cardinality` 对同一数组只返回一个值 2。

## 特殊语法

`CASE WHEN ... END`、`CAST(x AS type)`、`x IS NULL` 和 `x + y` 按 SQL 语法书写。公开签名索引不枚举语法结构。遇到类型错误时，先按[类型与 NULL 规则](../sql-language/README.md)核对输入，再查相关函数支持的参数。
