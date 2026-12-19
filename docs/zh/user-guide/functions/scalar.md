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

# 标量函数

[函数与运算符](README.md) · [签名索引](index.md)

## 清理字符串

```sql
SELECT upper(trim('  nova  ')), substr('NovaRocks', 5, 5);
```

结果为 `NOVA` 和 `Rocks`。`trim` 去掉首尾空格，`upper` 转大写。`substr` 的正起点从 1 数起，第 5 个字符是 R。

## 日期加减

```sql
SELECT date_add('day', 1, DATE '2024-02-28');
```

返回日期 `2024-02-29`。这里使用日期字面量，按日历加一天。要减一天可把第二个参数改成 `-1`。
处理带时区的时间戳时，先核对[对应的重载](index.md#d)及列类型。

## 数组取值

```sql
SELECT cardinality(ARRAY[10, 20]), element_at(ARRAY[10, 20], -1), element_at(ARRAY[10, 20], 3);
```

结果为 `2, 20, NULL`。`cardinality` 计算元素个数。`element_at` 的正下标从 1 开始，负数从尾部数起，超出长度时返回 NULL。要让每个元素独占一行，见[展开数组](README.md#展开数组)。

## 区分转换失败和业务默认值

```sql
SELECT coalesce(try_cast('bad' AS integer), 0), NULLIF(3, 3);
```

结果为 `0, NULL`。`try_cast` 无法把字符串转成整数时产生 NULL，`coalesce` 选择第一个非 NULL 的值，`NULLIF` 在两值相等时返回 NULL。
如果业务上需要区分脏数据和真实的零，保留原始列和转换结果，到展示时再补零。
