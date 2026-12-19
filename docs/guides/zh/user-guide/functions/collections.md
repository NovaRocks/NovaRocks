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

# 数组、映射与展开

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

一张订单可以有多个商品。先决定是要在订单内处理一个集合、将集合拆成多行，还是把多张订单汇成一个结果。按组收集见[聚合统计](statistics.md)。

## 取值与检查

数组从位置 1 开始。`array_position` 找不到时为 0。`element_at` 可以从末尾倒数，越界返回 NULL。`slice` 指定起点和长度，`trim_array` 移除末尾若干项。

```sql
WITH t(a) AS (VALUES ARRAY[7,3,7,9])
SELECT cardinality(a), a[2], array_first(a), array_last(a), element_at(a, -2),
       array_position(a, 7), array_position(a, 4), array_min(a), array_max(a) FROM t;
SELECT slice(ARRAY[7,3,9], 2, 2), trim_array(ARRAY[7,3,9], 1);
SELECT contains(ARRAY[1,NULL], 2), arrays_overlap(ARRAY[1,NULL], ARRAY[2]),
       contains_sequence(ARRAY[1,2,3], ARRAY[1,3]);
```

第一条依次得到 4、3、7、9、7、1、0、3、9。第二条分别保留 [3,9] 和 [7,3]。第三条前两个判断都受 NULL 影响，结果为 NULL。子序列必须连续，[1,3] 未命中。

## 去重、拼接和组合

对集合操作的结果显式排序再比较。`array_remove` 删去指定值，`array_histogram` 按元素计数。`array_join` 把数组渲染成字符串。

```sql
WITH t(a, b) AS (VALUES (ARRAY[2,1,2], ARRAY[2,3]))
SELECT array_sort(array_distinct(a)), array_sort(array_union(a,b)),
       array_intersect(a,b), array_except(a,b), array_remove(a,2),
       element_at(array_histogram(a),2) FROM t;
SELECT concat(ARRAY[1], ARRAY[2]), flatten(ARRAY[ARRAY[1,2], ARRAY[3]]),
       array_join(ARRAY['a',NULL,'b'], ',', '-');
SELECT sequence(1,5,2), repeat(7,2), cardinality(shuffle(ARRAY[1,2,3]));
SELECT cardinality(combinations(ARRAY[1,2,3,4],2)),
       cardinality(ngrams(ARRAY[1,2,3,4],2));
```

去重得 [1,2]，并集 [1,2,3]，交集 [2]，差集 [1]，移除 2 后只剩 1，原数组有两个 2。`flatten` 展平一层，`array_join` 用短横线替代 NULL。`sequence` 产生 [1,3,5]，`repeat` 重复值，`shuffle` 只打乱顺序。四项中任取两项有 6 组，连续两项只有 3 组。

## 按元素计算

`x -> 表达式` 让函数逐项使用元素 x。`filter` 保留命中项，`transform` 映射所有元素，`all_match`、`any_match`、`none_match` 分别检查全部、至少一个、没有一个。

```sql
WITH t(a) AS (VALUES ARRAY[1,2,3])
SELECT filter(a, x -> x > 1), transform(a, x -> x * 10),
       array_first(a, x -> x > 1), all_match(a, x -> x > 0),
       any_match(a, x -> x = 3), none_match(a, x -> x < 0) FROM t;
SELECT zip(ARRAY[1,2],ARRAY[10]),
       zip_with(ARRAY[1,2],ARRAY[10],(x,y) -> x + coalesce(y,0));
```

过滤后是 [2,3]，映射后是 [10,20,30]，首个匹配值是 2，三个判断都为 true。`zip` 对齐两侧位置，`zip_with` 按位置计算。第二个位置缺少右值，用 0 补齐后得到 [11,2]。

## 映射与重复键

`map` 分别接受键数组和值数组。按键读取用 `element_at`。`map_keys`、`map_values` 和 `map_entries` 分别取得键、值和键值对。不要依赖映射输出的排列顺序。

```sql
WITH t(m) AS (VALUES map(ARRAY['a','b'], ARRAY[1,2]))
SELECT array_sort(map_keys(m)), array_sort(map_values(m)),
       element_at(map_from_entries(map_entries(m)), 'b'),
       element_at(map_filter(m, (k,v) -> v > 1), 'a') FROM t;
SELECT element_at(multimap_from_entries(ARRAY[ROW('a',1),ROW('a',2)]),'a');
WITH t(m) AS (VALUES map(ARRAY['a','b'], ARRAY[1,2]))
SELECT element_at(transform_keys(m, (k,v) -> upper(k)),'A'),
       element_at(transform_values(m, (k,v) -> v * 2),'b') FROM t;
WITH t(a,b) AS (VALUES (map(ARRAY['x'],ARRAY[1]),map(ARRAY['x'],ARRAY[9])))
SELECT element_at(map_concat(a,b),'x'),
       element_at(map_zip_with(a,b,(k,v,w) -> v + w),'x') FROM t;
```

第一条可用 `map_from_entries` 还原映射，过滤后查 a 得到 NULL。多值映射把同一个键的两次输入都留下。转换键后用大写 A 查询得到 1，转换值后 b 对应 4。最后一条比较同名键的处理，拼接保留右边的 9，逐键求和得到 10。

## 按位置展开和保留空订单

`UNNEST` 需要左侧关系提供数组。一次传两个数组时按位置对齐，短的一边补 NULL。两个独立的 CROSS JOIN 会改变行数。

```sql
SELECT x,y FROM (VALUES (ARRAY[1,2],ARRAY['a'])) AS t(a,b)
CROSS JOIN UNNEST(a,b) AS u(x,y) ORDER BY x;
SELECT id, count(x) AS items, count(*) AS out_rows
FROM (VALUES (1,ARRAY[7,9]),(2,ARRAY[])) AS t(id,a)
LEFT JOIN UNNEST(a) AS u(x) ON TRUE GROUP BY id ORDER BY id;
SELECT entry FROM (VALUES (map(ARRAY['a'],ARRAY[7]))) t(m)
CROSS JOIN UNNEST(map_entries(m)) AS u(entry);
```

第一条得到 (1,a) 和 (2,NULL)。第二条订单 1 的两个计数都为 2。订单 2 的空数组在左连接中保留一行，`count(x)` 是 0，`count(*)` 是 1。直接传 MAP 会报错，先用 `map_entries` 转成数组，展开后每个键值对占一列 ROW。当前 `WITH ORDINALITY` 不支持。

## 签名索引中的双下划线名称

`__array_literal` 构造数组，`__array_element_at` 和 `__map_element_at` 按位置和键取值，`__array_struct_subfield` 按常量字段名投影 ROW 数组。普通 SQL 中优先使用 `ARRAY[...]`、下标和 `transform`，更容易看出每一步的含义。

```sql
SELECT __array_literal(1,2), __array_element_at(ARRAY[1,2],2),
       __map_element_at(map(ARRAY['a'],ARRAY[9]),'a');
WITH t(a) AS (VALUES ARRAY[CAST(ROW(7) AS ROW(id INTEGER))])
SELECT __array_struct_subfield(a,'id'), transform(a, r -> r.id) FROM t;
```

第一条得到 [1,2]、2、9。第二条的两种写法都取出 id 字段，得到只包含 7 的数组。

## 向量计算

`dot_product` 求点积，`euclidean_distance` 求欧氏距离。注意 `cosine_similarity` 越大越相似，`cosine_distance` 越小越相似。

```sql
WITH t(a,b) AS (VALUES (ARRAY[3e0,0e0], ARRAY[0e0,4e0]))
SELECT dot_product(a,b), euclidean_distance(a,b),
       cosine_similarity(a,b), cosine_distance(a,b) FROM t;
```

两个向量正交，结果为 0、5、0、1。做比较前先核对两个数组的维数以及各位置的特征含义。

## `reverse` 数组

<!-- doc:function (array(T)) -->

`reverse(array)` 返回元素类型相同的数组，原来的最后一个元素移到第一位。`reverse(ARRAY[1,NULL,3])` 得到 `[3,NULL,1]`。空数组仍为空，整个数组是 NULL 时返回 NULL。嵌套数组只颠倒最外层的次序。
