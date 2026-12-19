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

# 窗口函数

[函数与运算符](README.md) · [聚合函数](aggregate.md)

## 按交易顺序累计金额

```sql
SELECT id, amount,
       row_number() OVER (ORDER BY id) AS pos,
       lag(amount) OVER (ORDER BY id) AS prev,
       sum(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
FROM (VALUES (1, 10), (2, 20), (3, 5)) AS t(id, amount)
ORDER BY id;
```

| id | amount | pos | prev | running |
|---|---|---|---|---|
| 1 | 10 | 1 | NULL | 10 |
| 2 | 20 | 2 | 10 | 30 |
| 3 | 5 | 3 | 20 | 35 |

`row_number` 从 1 开始编号。`lag` 取上一笔金额，首行没有上一笔。这里将 `sum` 用作窗口聚合，窗口从首行延伸到当前行，因此第 2 行的累计值为 30，仍保留单笔金额 20。

窗口里的排序决定哪一笔在前，最后的 `ORDER BY` 决定输出顺序。如果业务时间会重复，请增加能区分交易的排序列。按客户独立累计时，在每个 `OVER` 中用 `PARTITION BY` 指定客户列，再写排序和窗口范围。
