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

数组表达式可以直接在 FROM 中展开。例如把商品编码和标签按位置配对。

```sql
SELECT code, label, pos
FROM UNNEST(ARRAY[7,7,9], ARRAY['ok','retry'])
     WITH ORDINALITY AS u(code,label,pos)
ORDER BY pos;
```

两次出现的 7 分别对应 ok 和 retry，位置是 1 和 2。第三行的编码是 9，标签为 NULL，位置是 3。这里的数组只求值一次。换成 `SELECT * FROM UNNEST((SELECT ARRAY[1,2]))` 会得到两行。标量子查询返回零行时等价于 NULL 数组，返回多行会报错。

要展开每笔订单自己的数组，将订单放在 JOIN 左侧。一次传两个数组时按位置对齐，短的一边补 NULL。两个独立的 CROSS JOIN 会改变行数。

```sql
SELECT x,y FROM (VALUES (ARRAY[1,2],ARRAY['a'])) AS t(a,b)
CROSS JOIN UNNEST(a,b) AS u(x,y) ORDER BY x;
SELECT id, count(x) AS items, count(*) AS out_rows
FROM (VALUES (1,ARRAY[7,9]),(2,ARRAY[])) AS t(id,a)
LEFT JOIN UNNEST(a) AS u(x) ON TRUE GROUP BY id ORDER BY id;
SELECT k,v FROM (VALUES (map(ARRAY['a'],ARRAY[7]))) t(m)
CROSS JOIN UNNEST(m) AS u(k,v);
```

第一条得到 (1,a) 和 (2,NULL)。第二条订单 1 的两个计数都为 2。订单 2 的空数组在左连接中保留一行，`count(x)` 是 0，`count(*)` 是 1。第三条从一条 MAP 记录中取出两列，键为 a，值为 7。

需要保留每个元素的位置时，加上 `WITH ORDINALITY`，并给最后一列起名。序号是 BIGINT，从每条左行的 1 开始。按父行和序号排序即可看清重复值的位置。

```sql
SELECT id, item, pos
FROM (VALUES (101, ARRAY['A',NULL,'A']), (102, ARRAY[]),
             (103, NULL), (104, ARRAY[NULL])) t(id, items)
LEFT JOIN UNNEST(items) WITH ORDINALITY AS u(item, pos) ON TRUE
ORDER BY id, pos;
```

订单 101 的两个 A 在第 1 和第 3 位，中间的 NULL 位于第 2 位。订单 102、103 都没有元素，左连接保留的行上 `pos` 为 NULL。订单 104 有一个值为 NULL 的元素，`pos` 为 1。多个数组共用一个序号，按最长数组的长度编号。

## 一张订单应当展开几行

先用[八条 JSON 记录](json.md#订单明细为什么是空的)确认原始状态，再为下游构造数量数组。转换失败产生的 NULL 不能替代原始诊断。

```sql
WITH orders(id,txt) AS (VALUES
 (1,'{"items":[2,3]}'), (2,'{}'), (3,'{"items":null}'), (4,NULL),
 (5,'{"items":[]}'), (6,'{"items":{"qty":2}}'), (7,'bad'), (8,'{"items":0}'))
SELECT id,TRY(CAST(json_parse(json_query(txt,'lax $.items' NULL ON ERROR)) AS ARRAY(INTEGER))) AS qty
FROM orders ORDER BY id;
```

只有订单 1 得到 [2,3]，订单 5 得到 []。其余都是 NULL，原因各异。对象和单个数不能直接当作这份数组。价格也不在原文中。以下保留订单 1、3、5，单独提供整数单价，再增加两笔对照。例中数量和单价必须按位置配对，金额以同一最小货币单位计算。

### 过滤和计算应当分开

```sql
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7]))
SELECT id,cardinality(qty),cardinality(price),
       filter(price,x->x IS NOT NULL),transform(price,x->x*100),
       reduce(price,BIGINT '0',(s,x)->s+x,s->s),
       reduce(price,BIGINT '0',(s,x)->s+coalesce(x,0),s->s)
FROM orders ORDER BY id;
```

| 订单 | 价格输入 | 过滤空价 | 放大 100 倍 | 直接累加 | 空价按 0 累加 |
|---|---|---|---|---:|---:|
| 1 | [10,5] | [10,5] | [1000,500] | 15 | 15 |
| 3 | NULL | NULL | NULL | NULL | NULL |
| 5 | [] | [] | [] | 0 | 0 |
| 9 | [10,NULL] | [10] | [1000,NULL] | NULL | 10 |
| 10 | [7,7] | [7,7] | [700,700] | 14 | 14 |

Lambda 中 x 是 INTEGER，过滤条件返回布尔值，transform 的结果是 ARRAY(INTEGER)。reduce 的 s 从 BIGINT 0 起步，遇到空元素时普通加法产生 NULL。最后一列只有在业务允许时才补零。过滤改变长度，先过滤一侧再与另一侧对齐可能把价格配给另一件商品。

### 对齐、补空和乘积

```sql
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7]))
SELECT id,n,p,n*p AS amount FROM orders LEFT JOIN UNNEST(qty,price) u(n,p) ON TRUE
ORDER BY id,n,p;
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7]))
SELECT id,count(*),count(n),count(p),sum(n*p) FROM orders
LEFT JOIN UNNEST(qty,price) u(n,p) ON TRUE GROUP BY id ORDER BY id;
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7]))
SELECT id,count(*),sum(n*p) FROM orders CROSS JOIN UNNEST(qty) u(n)
CROSS JOIN UNNEST(price) v(p) GROUP BY id ORDER BY id;
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7]))
SELECT id,count(*) FROM orders CROSS JOIN UNNEST(qty,price) u(n,p) GROUP BY id ORDER BY id;
```

| 订单 | 左连接行数 | 有数量 | 有价格 | 已知金额小计 | 分别展开的行数和错误金额 |
|---|---:|---:|---:|---:|---|
| 1 | 2 | 2 | 2 | 35 | 4 行，75 |
| 3 | 1 | 0 | 0 | NULL | 无行 |
| 5 | 1 | 0 | 0 | NULL | 无行 |
| 9 | 3 | 3 | 1 | 10 | 6 行，60 |
| 10 | 2 | 2 | 2 | 21 | 4 行，42 |

五笔订单经 LEFT JOIN … ON TRUE 得到九行，仍有五个订单号。单个多参数 CROSS JOIN 产生七行，分别展开得到十四行，两者都只剩三个订单号。n、p 和乘积在这里都是 INTEGER。9 的第二个价格本来就是 NULL，第三个位置因数组短而补空，不能仅凭返回的 p 区分。保留输入长度，把已知小计 10 与两笔价格待核对分开报告。在 WHERE 里过滤 p 还会把占位行一并去掉。

### 数组位置、映射和结构字段

```sql
SELECT a[1],element_at(a,-1),element_at(a,8) FROM (VALUES ARRAY[2,3]) t(a);
SELECT element_at(map(ARRAY['sku'],ARRAY[2]),'bad'),r.qty FROM (SELECT CAST(ROW(3) AS ROW(qty INTEGER)) AS r) t;
SELECT ARRAY[2,3][0];
SELECT ARRAY[2,3][-1];
SELECT element_at(ARRAY[2,3],0);
SELECT map(ARRAY['a','a'], ARRAY[1,2]);
```

前两句分别得到 (2,3,NULL) 和 (NULL,3)。普通下标从 1 开始，`element_at` 允许从末尾倒数，可用来查询不一定存在的键。后四条逐条验证，均返回 INVALID_FUNCTION_ARGUMENT。重复键先按业务规则选定一条再构造映射。比较 MAP 要核对键及对应值，不能依赖展开顺序。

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

## 数组的生成和连接

T、E 表示输入的元素类型。返回空数组时类型仍存在。可用 `CAST(ARRAY[] AS ARRAY(INTEGER))` 提供已知元素类型的空输入。整个数组为 NULL 与含 NULL 元素的数组不同。

### `sequence`

<!-- doc:function -->

`sequence(bigint, bigint) → array(bigint)`、`sequence(bigint, bigint, bigint) → array(bigint)`、`sequence(date, date) → array(date)`、`sequence(date, date, interval day(q) to second(r)) → array(date)`、`sequence(date, date, interval year(q) to month) → array(date)`、`sequence(timestamp(p), timestamp(p), interval day(q) to second(r)) → array(timestamp(max(p,r)))`、`sequence(timestamp(p), timestamp(p), interval year(q) to month) → array(timestamp(p))`

从起点向终点生成，恰好走到终点时包含它。整数和 DATE 默认按方向走一步或一天。显式步长须非零且方向正确。DATE 用整日或年月间隔，时间戳要给间隔。最多 10000 项。时间戳端点的精度不同时取较大者。起点写成未定型的 NULL 时按精度 3 参与推导，终点写成 NULL 时沿用起点的精度。

`SELECT element_at(sequence(1,6,2),-1)` 得到 `5`。需要直接生成整数行时，使用 [FROM TABLE(sequence(...))](table.md#sequence-表函数)。两种形式的默认步长和长度约束不同。

### `repeat`

<!-- doc:function -->

`repeat(T, bigint) → array(T)`

把第一项重复指定次数，0 得空数组，可重复 NULL。次数上限为 100000。

`SELECT cardinality(repeat(CAST(NULL AS INTEGER),3))` 得到 `3`。

### `slice`

<!-- doc:function -->

`slice(array(T), bigint, bigint) → array(T)`

按起点和非负长度取连续片段。位置从 1 起，负位置从尾数，0 无效。尾部不足只取剩余项。

`SELECT array_join(slice(ARRAY[1,2,3],-2,5),',')` 得到 `"2,3"`。

### `trim_array`

<!-- doc:function -->

`trim_array(array(E), bigint) → array(E)`

从尾部去掉给定个数，个数须在零和原长度之间。

`SELECT cardinality(trim_array(ARRAY[1,2,3],2))` 得到 `1`。

### `flatten`

<!-- doc:function -->

`flatten(array(array(T))) → array(T)`

将二维数组按外层次序展开一级，空的子数组不贡献元素。

`SELECT array_join(flatten(ARRAY[ARRAY[1],ARRAY[2,3]]),',')` 得到 `"1,2,3"`。

### `ngrams`

<!-- doc:function -->

`ngrams(array(T), integer) → array(array(T))`

按窗口宽度切连续子数组，宽度要为正，大于原长时返回包含原数组的一项，所有窗口的元素总数不超过 1000000。

`SELECT cardinality(ngrams(ARRAY[1,2,3],2))` 得到 `2`。

### `combinations`

<!-- doc:function -->

`combinations(array(T), integer) → array(array(T))`

按位置取指定大小的组合，宽度为 0 至 5。检查全部组合所含元素总量，上限 100000，不依赖组合的输出次序。

`SELECT cardinality(combinations(ARRAY[1,2,3],2))` 得到 `3`。

### `shuffle`

<!-- doc:function -->

`shuffle(array(E)) → array(E)`

随机打乱位置，元素多重集不变。检查元素个数或排序后的内容。

`SELECT cardinality(shuffle(ARRAY[1,1,3]))` 得到 `3`。

## 按元素类型拼接

文本和二进制形式参阅[字符串](strings.md#concat-文本)与[字节串](binary.md#concat-字节)。

### `concat` 数组

<!-- doc:function (T, array(T)) | (array(T), T) | (array(T), array(T)...) -->

`concat(T, array(T)) → array(T)`、`concat(array(T), T) → array(T)`、`concat(array(T), array(T)...) → array(T)`

把单个元素放到数组左侧、右侧，或按顺序接合两个以上数组。各项要能确定共同元素类型，保留重复值。

`SELECT array_join(concat(0,concat(ARRAY[1],ARRAY[2])),',')` 得到 `"0,1,2"`。

## 元素、位置与集合

数组下标从 1 起。`ARRAY[1][2]` 报 INVALID_FUNCTION_ARGUMENT，`element_at(ARRAY[1],2)` 返回 NULL。查 MAP 时同样要选缺键策略，`m[k]` 要求键存在。集合运算需要有相应相等性语义的元素，结果若需要固定次序可再排序。

### `cardinality`

<!-- doc:function -->

`cardinality(array(T)) → bigint`、`cardinality(map(K,V)) → bigint`、`cardinality(HyperLogLog) → bigint`、`cardinality(SetDigest) → bigint`

返回数组项数或 MAP 的键数，包括值为空的项。容器本身为空值时返回 NULL。传入 [HyperLogLog 摘要](statistics.md#approx_set) 时返回不同值的估计数，空摘要返回 0，NULL 摘要返回 NULL。传入 [SetDigest 摘要](statistics.md#make_set_digest) 时，样本未满返回保留的键数，达到容量时返回内嵌 HyperLogLog 的估计值。

`SELECT cardinality(ARRAY[1,NULL]),cardinality(map())` 得到 `[2,0]`。

### `element_at`

<!-- doc:function -->

`element_at(array(T), bigint) → T`、`element_at(map(K,V), K) → V`、`element_at(map(unknown,V), any) → V`

数组正下标从头取，负下标从尾数，越界返回 NULL，0 会报错。MAP 按键取值，缺键或空 MAP 返回 NULL。区分缺键与空值时先查 map_keys。

`SELECT element_at(ARRAY[1,2],-1),element_at(ARRAY[1,2],3),element_at(map(),'a')` 得到 `[2,null,null]`。

### `array_first`

<!-- doc:function -->

`array_first(array(E)) → E`、`array_first(array(E), function(E,boolean)) → E`

取首项或首个使谓词为真的元素，空数组或无匹配时为 NULL。

`SELECT array_first(ARRAY[1,2,3],x -> x > 1)` 得到 `2`。

### `array_last`

<!-- doc:function -->

`array_last(array(E)) → E`

取最后一个元素，空数组或末项为 NULL 时得到 NULL。

`SELECT array_last(ARRAY[1,2])` 得到 `2`。

### `array_position`

<!-- doc:function -->

`array_position(array(T), T) → bigint`

取首次相等的位置，未命中为 0。用作下标前先处理 0。

`SELECT array_position(ARRAY[1,NULL],3)` 得到 `0`。

### `contains`

<!-- doc:function -->

`contains(array(T), T) → boolean`

有相等项为 true。没有相等项但存在无法确定的比较时为 NULL。

`SELECT contains(ARRAY[1,NULL],3)` 得到 NULL。

`contains(varchar, ipaddress) → boolean`

判断 [IP 地址](../sql-language/types.md#ip-地址)是否在 CIDR 网段内。`192.0.2.0/24` 这类点分 IPv4 网段的前缀为 0 到 32，主机位须为零。冒号写法的前缀为 0 到 128，不检查其余位。`0.0.0.0/0` 只包含 IPv4 地址，`::/0` 包含全部地址。网段无效时报错。

`SELECT contains('192.0.2.0/24', IPADDRESS '192.0.2.7')` 得到 true。

### `contains_sequence`

<!-- doc:function -->

`contains_sequence(array(T), array(T)) → boolean`

检查第二个数组能否按原顺序连续出现，不能跨过中间项。

`SELECT contains_sequence(ARRAY[1,2,3],ARRAY[1,3])` 得到 `false`。

### `array_min`

<!-- doc:function -->

`array_min(array(T)) → T`

取可排序元素的最小值。空数组或有 NULL 元素时结果为 NULL。

`SELECT array_min(ARRAY[3,1,2])` 得到 `1`。

### `array_max`

<!-- doc:function -->

`array_max(array(T)) → T`

取可排序元素的最大值。空数组或有 NULL 元素时结果为 NULL。

`SELECT array_max(ARRAY[1,NULL])` 得到 NULL。

### `array_remove`

<!-- doc:function -->

`array_remove(array(T), T) → array(T)`

移除所有与第二项相等的值，保留剩余元素的顺序。

`SELECT array_join(array_remove(ARRAY[1,2,1],1),',')` 得到 `"2"`。

### `array_join`

<!-- doc:function -->

`array_join(array(T), varchar) → varchar`、`array_join(array(T), varchar, varchar) → varchar`

把元素转为文本后以第二项连接。默认略过 NULL，第三项指定其替代文本。

`SELECT array_join(ARRAY[1,NULL,3],',','?')` 得到 `"1,?,3"`。

### `array_histogram`

<!-- doc:function -->

`array_histogram(array(T)) → map(T,bigint)`

返回元素到出现次数的 MAP，忽略 NULL。不要依赖 MAP 的显示顺序。

`SELECT element_at(array_histogram(ARRAY[2,2,NULL]),2)` 得到 `2`。

### `array_distinct`

<!-- doc:function -->

`array_distinct(array(T)) → array(T)`

去掉重复项，重复的 NULL 只保留一次。

`SELECT cardinality(array_distinct(ARRAY[1,1,NULL,NULL]))` 得到 `2`。

### `array_intersect`

<!-- doc:function -->

`array_intersect(array(T), array(T)) → array(T)`

取两个数组中都有的元素，每种只保留一次。

`SELECT cardinality(array_intersect(ARRAY[1,1,2],ARRAY[1,3]))` 得到 `1`。

### `array_union`

<!-- doc:function -->

`array_union(array(E), array(E)) → array(E)`

合并并去重，若要保留重复项改用 concat。

`SELECT cardinality(array_union(ARRAY[1,2],ARRAY[2,3]))` 得到 `3`。

### `array_except`

<!-- doc:function -->

`array_except(array(E), array(E)) → array(E)`

保留左边有而右边没有的不同元素，参数顺序影响结果。

`SELECT array_join(array_except(ARRAY[1,1,2],ARRAY[2]),',')` 得到 `"1"`。

### `arrays_overlap`

<!-- doc:function -->

`arrays_overlap(array(T), array(T)) → boolean`

有公共非空元素即为 true，没有明确命中但有未知比较时可能为 NULL。

`SELECT arrays_overlap(ARRAY[1,NULL],ARRAY[2])` 得到 NULL。

## Lambda、排序与逐项配对

Lambda 的参数来自输入类型。例如 `ARRAY[1,NULL]` 的 `x` 是可空 INTEGER，`x > 0` 返回 BOOLEAN 或 NULL。filter 只保留 true，transform 保留每个位置。zip_with 的两个形参可来自不同元素类型。

### `filter`

<!-- doc:function -->

`filter(array(T), function(T,boolean)) → array(T)`

把元素传给布尔谓词，false 和 NULL 都不保留。没有命中的结果是同类型空数组。

`SELECT cardinality(filter(ARRAY[1,NULL,2],x -> x > 4))` 得到 `0`。

### `transform`

<!-- doc:function -->

`transform(array(T), function(T,U)) → array(U)`

逐项将 T 映射成 U。空元素也交给 Lambda，可显式替换。

`SELECT array_join(transform(ARRAY[1,NULL],x -> coalesce(x,0)+1),',')` 得到 `"2,1"`。

### `reduce`

<!-- doc:function -->

`reduce(array(T), S, function(S,T,S), function(S,R)) → R`

按数组顺序把元素累积成一个结果。第二个参数给出初始状态，第三个参数接收上一次的状态和当前元素，返回下一次使用的状态。最后一个参数只调用一次，把最终状态转换成结果，结果类型可以和状态类型不同。

```sql
SELECT reduce(ARRAY[1, NULL, 2], 0,
              (s, x) -> s * 10 + coalesce(x, 0),
              s -> CAST(s AS VARCHAR));
```

状态从 0 依次变为 1、10、102，最后得到字符串 `'102'`。NULL 元素也会传给更新函数。去掉 `coalesce` 后，第二次更新得到 NULL，后续乘加和最终转换也得到 NULL。

空数组会直接把初值交给结果函数。例如 `SELECT reduce(CAST(ARRAY[] AS ARRAY(INTEGER)), 7, (s, x) -> s + x, s -> s * 2)` 得到 `14`。数组本身为 NULL 时返回 NULL，连初值也不求值。初值可以是带类型的 NULL。

初值与更新结果共同确定状态类型 S。需要累加大整数时可从 `CAST(0 AS BIGINT)` 开始。更新函数的返回类型必须符合所选状态类型，若只需改变输出类型，在最后一步转换。

### `all_match`

<!-- doc:function -->

`all_match(array(T), function(T,boolean)) → boolean`

有 false 即为 false，无 false 但有未知则为 NULL，空数组为 true。

`SELECT all_match(ARRAY[1,NULL],x -> x>0)` 得到 NULL。

### `any_match`

<!-- doc:function -->

`any_match(array(T), function(T,boolean)) → boolean`

有 true 即为 true，无 true 但有未知则为 NULL，空数组为 false。

`SELECT any_match(ARRAY[1,NULL],x -> x>3)` 得到 NULL。

### `none_match`

<!-- doc:function -->

`none_match(array(T), function(T,boolean)) → boolean`

有 true 即为 false，无 true 但有未知则为 NULL，空数组为 true。

`SELECT none_match(ARRAY[1,2],x -> x>2)` 得到 `true`。

### `array_sort`

<!-- doc:function -->

`array_sort(array(T)) → array(T)`、`array_sort(array(T), function(T,T,integer)) → array(T)`

默认升序且 NULL 排在最后。可传比较器，两个参数为元素，按小于、相等、大于返回整数 −1、0、1。自定义排序须考虑 NULL。

`SELECT array_join(array_sort(ARRAY[3,NULL,1]),',','?')` 得到 `"1,3,?"`。

### `zip`

<!-- doc:function -->

`zip(array(T1), array(T2)) → array(row(T1,T2))`、`zip(array(T1), array(T2), array(T3)) → array(row(T1,T2,T3))`、`zip(array(T1), array(T2), array(T3), array(T4)) → array(row(T1,T2,T3,T4))`、`zip(array(T1), array(T2), array(T3), array(T4), array(T5)) → array(row(T1,T2,T3,T4,T5))`

按位置把 2 至 5 个数组组成 ROW 数组。长度取最长，短侧缺项补 NULL。

`SELECT typeof(zip(ARRAY[1,2],ARRAY['a']))` 得到 `"array(row(integer, varchar(1)))"`。

### `zip_with`

<!-- doc:function -->

`zip_with(array(T), array(U), function(T,U,R)) → array(R)`

两数组对齐后交给二元函数，短侧按 NULL 处理，输出元素类型取 Lambda 返回类型。

`SELECT array_join(zip_with(ARRAY[1,2],ARRAY[10],(x,y) -> x+coalesce(y,0)),',')` 得到 `"11,2"`。

## 键值构造和变换

MAP 的键唯一且非空，值可为空。下面的例子按键或按总数检查，避免把顺序当成契约。Lambda 中 k 是键，v 是值。合并时可用 coalesce 指定缺项处理办法。

### `map`

<!-- doc:function -->

`map() → map(unknown,unknown)`、`map(array(K), array(V)) → map(K,V)`

无参构造空映射，键值类型均为 unknown。双参用等长的键、值数组按位置配对。重复键会失败。

`SELECT element_at(map(ARRAY['a'],ARRAY[7]),'a')` 得到 `7`。

### `map_keys`

<!-- doc:function -->

`map_keys(map(K,V)) → array(K)`

返回键数组，适合先判断键是否存在。

`SELECT contains(map_keys(map(ARRAY['a'],ARRAY[7])),'a')` 得到 `true`。

### `map_values`

<!-- doc:function -->

`map_values(map(K,V)) → array(V)`

返回值数组，不会按值去重。

`SELECT cardinality(map_values(map(ARRAY['a','b'],ARRAY[7,7])))` 得到 `2`。

### `map_entries`

<!-- doc:function -->

`map_entries(map(K,V)) → array(row(K,V))`

把每个条目转成一个二字段 ROW。用 `UNNEST(map_entries(m)) AS u(k,v)` 或直接用 `UNNEST(m) AS u(k,v)` 取得键和值。

`SELECT cardinality(map_entries(map(ARRAY['a'],ARRAY[7])))` 得到 `1`。

### `map_from_entries`

<!-- doc:function -->

`map_from_entries(array(row(K,V))) → map(K,V)`

从二字段 ROW 数组取第一项为键、第二项为值。重复键不能覆盖。

`SELECT element_at(map_from_entries(ARRAY[ROW('a',7)]),'a')` 得到 `7`。

### `multimap_from_entries`

<!-- doc:function -->

`multimap_from_entries(array(row(K,V))) → map(K,array(V))`

把同键的多个值汇入一个数组，适合保留一对多关系。

`SELECT cardinality(element_at(multimap_from_entries(ARRAY[ROW('a',1),ROW('a',2)]),'a'))` 得到 `2`。

### `map_concat`

<!-- doc:function -->

`map_concat(map(K,V), map(K,V), map(K,V)...) → map(K,V)`

按从左到右合并至少两份映射，重复键取最后一个映射的值。

`SELECT element_at(map_concat(map(ARRAY[1],ARRAY[2]),map(ARRAY[1],ARRAY[3])),1)` 得到 `3`。

### `map_filter`

<!-- doc:function -->

`map_filter(map(K,V), function(K,V,boolean)) → map(K,V)`

保留使二元谓词为 true 的键值对，键、值类型均不变。

`SELECT cardinality(map_filter(map(ARRAY[1,2],ARRAY[3,4]),(k,v) -> v>3))` 得到 `1`。

### `transform_keys`

<!-- doc:function -->

`transform_keys(map(K1,V), function(K1,V,K2)) → map(K2,V)`

把 (k,v) 映射为新键，原值保留。新键不能为 NULL 或相互重复。

`SELECT element_at(transform_keys(map(ARRAY[1],ARRAY[7]),(k,v) -> k+1),2)` 得到 `7`。

### `transform_values`

<!-- doc:function -->

`transform_values(map(K,V1), function(K,V1,V2)) → map(K,V2)`

保留每个键，用 (k,v) 计算新值，允许改变值类型。

`SELECT element_at(transform_values(map(ARRAY[1],ARRAY[7]),(k,v) -> k+v),1)` 得到 `8`。

### `map_zip_with`

<!-- doc:function -->

`map_zip_with(map(K,V1), map(K,V2), function(K,V1,V2,V3)) → map(K,V3)`

遍历两份映射的键并集，依次传键、左值、右值，缺少一边时传入 NULL。

`SELECT element_at(map_zip_with(map(ARRAY[1],ARRAY[7]),map(ARRAY[2],ARRAY[3]),(k,a,b) -> coalesce(a,b)),2)` 得到 `3`。

## 表达式对应的公开名称

下列名字在公开清单中可查到。业务查询可优先使用 ARRAY 构造、下标或具名字段。更多对照见[双下划线名称](#签名索引中的双下划线名称)。

### `__array_literal`

<!-- doc:function -->

`__array_literal(T...) → array(T)`

按共同元素类型和输入次序构造数组，对应 ARRAY 构造式。

`SELECT cardinality(__array_literal(1,2))` 得到 `2`。

### `__array_element_at`

<!-- doc:function -->

`__array_element_at(array(T), bigint) → T`、`__array_element_at(array(T), integer) → T`

按整数位置提取一个数组元素，普通写法是 `a[2]`。要允许越界返回 NULL，选择 element_at。

`SELECT __array_element_at(ARRAY[1,2],2)` 得到 `2`。

### `__map_element_at`

<!-- doc:function -->

`__map_element_at(map(K,V), K) → V`、`__map_element_at(map(unknown,V), any) → V`

按键取映射值，对应 MAP 下标。允许键不存在时改用 element_at。

`SELECT __map_element_at(map(ARRAY['a'],ARRAY[9]),'a')` 得到 `9`。

### `__array_struct_subfield`

<!-- doc:function -->

`__array_struct_subfield(array(row(...)), varchar) → array(T)`

用常量列名从具名 ROW 数组取同一字段。常用写法是 `transform(a,r -> r.id)`。

`SELECT element_at(__array_struct_subfield(ARRAY[CAST(ROW(7) AS ROW(id INTEGER))],'id'),1)` 得到 `7`。

## 度量向量

稠密数组按下标对齐，长度不同会报 INVALID_FUNCTION_ARGUMENT。零向量没有方向，不能用来求余弦。余弦输入含空元素时先处理缺失值。结果为 DOUBLE，比较近似结果时保留容差。

### `dot_product`

<!-- doc:function -->

`dot_product(array(double), array(double)) → double`

把两个等长向量按坐标相乘再求和。

`SELECT dot_product(ARRAY[3e0,0e0],ARRAY[0e0,4e0])` 得到 `0`。

### `euclidean_distance`

<!-- doc:function -->

`euclidean_distance(array(double), array(double)) → double`

对对应坐标差的平方和开平方，相同向量的距离为 0。

`SELECT euclidean_distance(ARRAY[3e0,0e0],ARRAY[0e0,4e0])` 得到 `5`。

### `cosine_similarity`

<!-- doc:function -->

`cosine_similarity(array(double), array(double)) → double`

按点积除以两个向量的模长乘积，正交时为 0，同方向时约为 1。

`SELECT cosine_similarity(ARRAY[3e0,0e0],ARRAY[0e0,4e0])` 得到 `0`。

### `cosine_distance`

<!-- doc:function -->

`cosine_distance(array(double), array(double)) → double`、`cosine_distance(map(varchar,double), map(varchar,double)) → double`

用 1 减去余弦相似度。稀疏向量可用字符串键的 MAP，按特征名对齐，缺少的特征按零处理。

`SELECT cosine_distance(map(ARRAY['a'],ARRAY[1e0]),map(ARRAY['b'],ARRAY[1e0]))` 得到 `1`。

## 展开前保留的三组样本

空整数数组 `CAST(ARRAY[] AS ARRAY(INTEGER))` 产生零个元素。`ARRAY[1,2]` 与 `ARRAY['a']` 配对时第二个位置的文本为空值。`ARRAY[CAST(ROW(7) AS ROW(id INTEGER))]` 则有一个 ROW 元素，展开时先确认返回列结构，再按名字读 id。参照[按位置展开](#按位置展开和保留空订单)选择保留空订单的连接形式。

## 在 FROM 中展开数组和 MAP

不引用其他表时可以直接写 `FROM UNNEST(ARRAY[1,2]) AS u(x)`。引用左表字段时写 `CROSS JOIN UNNEST(t.items) AS u(x)`。普通交叉展开会丢掉只有空数组的左行，要保留左行用 `LEFT JOIN UNNEST(...) AS u(...) ON TRUE`。用 `UNNEST(a,b) WITH ORDINALITY AS u(x,y,pos)` 同时取得两个数组的元素及位置。用 `UNNEST(m) AS u(k,v)` 直接取得 MAP 的键和值。见[连接语句](../sql-statements/join.md)。

### `unnest`

<!-- doc:function -->

`unnest((array(T) or array(row(F...)) or map(K,V))...) → relation((T or F... or (K,V))...)`

同一个调用按位置对齐数组元素和 MAP 条目，行数取最长输入的长度。普通数组占一列，MAP 依次占键、值两列。ROW 数组按字段顺序展开第一层，嵌套的 ROW 仍是一个值。两次独立的 CROSS JOIN 则形成组合。

```sql
SELECT k, v, label, pos
FROM UNNEST(MAP(ARRAY[7], ARRAY[CAST(NULL AS VARCHAR)]), ARRAY['first','extra'])
WITH ORDINALITY AS u(k,v,label,pos)
ORDER BY pos;
```

| k | v | label | pos |
|---|---|---|---|
| 7 | NULL | first | 1 |
| NULL | NULL | extra | 2 |

第一行的键 7 有一个真实的 NULL 值。第二行只有数组元素，键和值一起补 NULL。每个 MAP 条目只占一个位置，所有输入共用末列序号。序号反映本次读取的条目位置，不保证按键排序。空 MAP 和 NULL MAP 长度都是零。若所有输入长度都为零，CROSS JOIN 没有输出，LEFT JOIN … ON TRUE 保留父行，序号为 NULL。

例如，`SELECT u.id FROM (VALUES (ARRAY[CAST(ROW(7) AS ROW(id INTEGER))])) t(a) CROSS JOIN UNNEST(a) AS u(id)` 得到 `7`。不给列别名时保留已声明的字段名。匿名字段可用星号读出，重名字段用完整的列别名列表区分。只有显式关系别名才可用作限定名。

```sql
SELECT sku,qty,pos
FROM UNNEST(CAST(ARRAY[ROW('A',2),NULL,ROW(NULL,NULL)]
                 AS ARRAY(ROW(sku VARCHAR,qty INTEGER))))
WITH ORDINALITY AS u(sku,qty,pos)
ORDER BY pos;
```

第一行是 (A,2,1)。第二个元素是 NULL，第三个元素是字段都为空的 ROW。两行的 sku 和 qty 都为 NULL，序号依次为 2 和 3。需要区分这两种情况时，用 `UNNEST(transform(a, e -> ROW(e))) AS u(x)` 显式包装，展开后 `x` 就是原来的整行。已有视图请先查阅[行数组展开的升级步骤](../connectors/iceberg/row-unnest-upgrade.md)。

```sql
SELECT x,y FROM (VALUES (ARRAY[1,2],ARRAY['a','b','c'])) t(a,b)
CROSS JOIN UNNEST(a,b) u(x,y) ORDER BY y;
SELECT count(*) FROM (VALUES (ARRAY[1,2],ARRAY['a','b','c'])) t(a,b)
CROSS JOIN UNNEST(a) u(x) CROSS JOIN UNNEST(b) v(y);
SELECT count(*) FROM (VALUES CAST(ARRAY[] AS ARRAY(INTEGER))) t(a)
CROSS JOIN UNNEST(a) u(x);
```

第一条得到 (1,a)、(2,b)、(NULL,c)。第二条得到 2 × 3 = 6 行的计数。第三条没有可展开的元素，计数为 0。

继续按[地区和日期核对五笔订单](window-frame.md#同一天的订单为何累计值相同)。
