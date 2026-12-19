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

# 窗口边界、相邻行与分布

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

[窗口函数入门](window.md)介绍分区、累计与并列排名。下面把同一组输入按编号排序，观察窗口中的哪些行参与计算。

## 比较相邻两行

`lag` 取之前的行，`lead` 取之后的行。第二个参数是偏移量，第三个参数处理目标位置超出分区的情况。

```sql
SELECT id, x,
       lag(x) OVER (ORDER BY id) AS prev_x,
       lead(x, 1, 0) OVER (ORDER BY id) AS next_x
FROM (VALUES (1,10),(2,30),(3,20)) t(id,x)
ORDER BY id;
```

第一行没有前项，prev_x 为 NULL。第二行两侧是 10 和 20。最后一行没有后项，next_x 为 0。第三个参数不会替换目标行本身的空值。

## 当前帧与整个分区

`first_value` 和 `last_value` 返回窗口帧内的首尾值。`ROWS` 的边界按排序后的行位置计算。每个窗口都写明排序和帧，当前不支持引用命名窗口。

```sql
SELECT id,
       first_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS first_x,
       last_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS so_far,
       last_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS final_x
FROM (VALUES (1,10),(2,30),(3,20)) t(id,x)
ORDER BY id;
```

第一列窗口结果恒为 10。以当前行为止时，尾值随行变化为 10、30、20。把终点延伸到分区末尾后，每行都能看到最后的 20。

## 分桶、相对排名和累计占比

`ntile` 按排序位置把行分成若干组。`percent_rank` 按名次计算相对位置。`cume_dist` 计入与当前值并列的全部行。

```sql
SELECT id, x, ntile(2) OVER (ORDER BY x,id) AS bucket,
       percent_rank() OVER (ORDER BY x) AS pct,
       cume_dist() OVER (ORDER BY x) AS cumulative
FROM (VALUES (1,10),(2,10),(3,20),(4,30)) t(id,x)
ORDER BY x,id;
```

两个 10 都在第一桶。它们的相对名次是 0，累计占比已经是 2/4。20 的相对名次为 (3−1)/(4−1)，累计占比是 3/4。最后一行两项都为 1。只在分桶时用 id 来决定并列值的先后，否则并列关系也会改变。
