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

# 极值、统计和有序聚合

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

先读[计数、空值与条件聚合](aggregate.md)。需要保留每条明细时，使用[窗口函数](window.md)。

## 由极值找到对应的记录

`max` 和 `min` 比较数值本身。`max_by(x,y)` 和 `min_by(x,y)` 按 y 选择 x。`any_value` 适合组内非空值相同，或明确允许任取一个非空值的场景。

```sql
WITH t(sku, n) AS (VALUES ('a',2),('b',5),('c',1))
SELECT min(n), max(n), min_by(sku,n), max_by(sku,n),
       max(n,2), min(n,2), any_value('shop') FROM t;
```

最小值 1 对应 c，最大值 5 对应 b。前两大是 [5,2]，前两小是 [1,2]。若多个商品并列且必须选定一个，用 [row_number 加稳定排序键](window.md#每个地区只取一笔)。

## 汇总真假和明细

`bool_and` 和 `bool_or` 分别检查所有或任一有效输入为真。`count_if` 数为真的行。`array_agg` 和 `listagg` 的顺序在聚合内部指定。

```sql
WITH t(ok) AS (VALUES TRUE,FALSE,NULL)
SELECT count_if(ok), bool_and(ok), bool_or(ok) FROM t;
WITH t(s,n) AS (VALUES ('a',2),('b',1))
SELECT array_agg(s ORDER BY n), listagg(s, ',') WITHIN GROUP (ORDER BY n),
       element_at(map_agg(s,n),'a') FROM t;
```

第一条得到 1、false、true。第二条分别得到顺序为 b、a 的数组、文本 b,a 和数值 2。要按键回查，用 `map_agg` 前先确保键唯一。

## 样本和总体

同一组数据，按总体计算时除以有效值数，按样本计算时分母减一。`variance` 与 `var_samp` 同义，`stddev` 与 `stddev_samp` 同义。

```sql
WITH t(x) AS (VALUES 1e0,2e0,3e0)
SELECT round(var_pop(x),4), var_samp(x), variance(x),
       round(stddev_pop(x),4), stddev_samp(x), stddev(x) FROM t;
WITH t(x,y) AS (VALUES (1e0,2e0),(2e0,4e0),(3e0,6e0))
SELECT round(corr(x,y),4), round(covar_pop(x,y),4), covar_samp(x,y) FROM t;
```

三项的均值为 2，离均差平方和为 2。总体方差约 0.6667，样本方差为 1，对应标准差约 0.8165 和 1。第二组 y 总是 x 的两倍，相关系数为 1，总体与样本协方差分别约 1.3333 和 2。

## 估算基数、分位数和高频项

`approx_distinct` 估算不同值个数，`approx_percentile` 接受一个分位或分位数组。`approx_most_frequent` 的首项限定返回的高频项数，第三项指定跟踪容量。

```sql
WITH t(x) AS (VALUES 1,2,2,2,5)
SELECT count(DISTINCT x), approx_distinct(x),
       approx_percentile(CAST(x AS BIGINT), 0.5),
       element_at(approx_most_frequent(2, CAST(x AS BIGINT), 10), 2) FROM t;
```

原始值有 3 种，中间一项是 2，2 出现 3 次。可在小数据上用这些值校对参数，近似函数处理大数据时可能存在误差。需要精确去重时继续用 `count(DISTINCT x)`。
