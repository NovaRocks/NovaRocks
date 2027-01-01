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

先读[计数、空值与条件聚合](aggregate.md)。需要保留每条明细时，使用[窗口函数](window.md)。需要跨日合并时，先[选择摘要类型](../sql-language/types.md#摘要颜色和路径)，再[核对保存与恢复](#按日保存和恢复摘要)。

## 由极值找到对应的记录

`max` 和 `min` 比较数值本身。`max_by(x,y)` 和 `min_by(x,y)` 按 y 选择 x。`any_value` 适合组内非空值相同，或明确允许任取一个非空值的场景，也可以写成 `arbitrary`。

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

### 实参类型与样本数

单列方差和标准差返回 DOUBLE。使用 DISTINCT 时，BIGINT 先按整数去重，再转换成 DOUBLE 计算离差。例如 9007199254740992 和 9007199254740993 是两个不同的整数，转成 DOUBLE 后相等。直接对两个整数计算去重样本方差得到 0，先显式转成 DOUBLE 则只剩一个样本，得到 NULL。

协方差和相关系数对两个实参一起选型。整数、DECIMAL 或 REAL 的组合使用 REAL，任一实参为 DOUBLE 时使用 DOUBLE。去重在转换后进行。需要保留 16777216 和 16777217 的区别时，先把输入转为 DOUBLE。只把最终结果转成 DOUBLE 无法恢复被合并的样本。已有视图如果按 DOUBLE 声明了这类结果，重新绑定时应核对输入类型，必要时用显式转换重新定义视图。

当某一列为常数或计算出的相关系数不是有限数时，`corr` 返回 NULL。含 NaN 或无穷的输入可能使方差和协方差返回 NaN。参见[窗口统计中的重复观测](window-frame.md#按观测对去重)。

## 方差和相关性逐项查阅

单列计算忽略 NULL。两列计算只保留两侧都有效的成对输入。设剩余数为 n，样本量不足 2 时样本方差和样本协方差为空。空输入的总体统计也没有值。下例按所示小数位比较浮点近似结果。

### `var_pop`

<!-- doc:function -->

`var_pop(bigint) → double`、`var_pop(double) → double`

总体方差，离均差平方和除以 n。

`SELECT round(var_pop(x),4) FROM (VALUES 1e0,2e0,3e0) t(x)` 得到 `0.6667`。

### `var_samp`

<!-- doc:function -->

`var_samp(bigint) → double`、`var_samp(double) → double`

样本方差，分母为 n−1。

`SELECT var_samp(x) FROM (VALUES 1e0,2e0,3e0) t(x)` 得到 `1`。

### `variance`

<!-- doc:function -->

`variance(bigint) → double`、`variance(double) → double`

与 [var_samp](#var_samp) 同义。只有一个样本时无法估计。

`SELECT variance(x) FROM (VALUES 1e0) t(x)` 得到 NULL。

### `stddev_pop`

<!-- doc:function -->

`stddev_pop(bigint) → double`、`stddev_pop(double) → double`

总体方差的平方根，量纲与输入相同。

`SELECT round(stddev_pop(x),4) FROM (VALUES 1e0,2e0,3e0) t(x)` 得到 `0.8165`。

### `stddev_samp`

<!-- doc:function -->

`stddev_samp(bigint) → double`、`stddev_samp(double) → double`

样本方差的平方根。

`SELECT stddev_samp(x) FROM (VALUES 1e0,2e0,3e0) t(x)` 得到 `1`。

### `stddev`

<!-- doc:function -->

`stddev(bigint) → double`、`stddev(double) → double`

与 [stddev_samp](#stddev_samp) 同义。

`SELECT stddev(x) FROM (VALUES 1e0,2e0,3e0) t(x)` 得到 `1`。

### `covar_pop`

<!-- doc:function -->

`covar_pop(double, double) → double`、`covar_pop(real, real) → real`

成对离均差乘积之和除以有效对数。

`SELECT covar_pop(x,y) FROM (VALUES (1e0,2e0),(3e0,6e0)) t(x,y)` 得到 `2`。

### `covar_samp`

<!-- doc:function -->

`covar_samp(double, double) → double`、`covar_samp(real, real) → real`

成对离均差乘积之和除以有效对数减一。

`SELECT covar_samp(x,y) FROM (VALUES (1e0,2e0),(3e0,6e0)) t(x,y)` 得到 `4`。

### `corr`

<!-- doc:function -->

`corr(double, double) → double`、`corr(real, real) → real`

衡量线性相关程度。需要足够多的有效对，并检查两列是否都有变化。

`SELECT round(corr(x,y),4) FROM (VALUES (1e0,2e0),(3e0,6e0)) t(x,y)` 得到 `1`。

## 几何平均、分布形状和线性回归逐项查阅

这些函数同样忽略 NULL，两列计算只保留两侧都有效的成对输入，没有有效输入时返回 NULL。

### `geometric_mean`

<!-- doc:function -->

`geometric_mean(bigint) → double`、`geometric_mean(double) → double`、`geometric_mean(real) → real`

n 个值乘积的 n 次方根，适合求平均增长倍数。它按对数的均值计算，请传入正数。在其余值均为有限正数时，含 0 的结果为 0，含负数的结果为 NaN。

`SELECT round(geometric_mean(x),4) FROM (VALUES 2,8,NULL) t(x)` 得到 `4`。

### `skewness`

<!-- doc:function -->

`skewness(bigint) → double`、`skewness(double) → double`

偏度，描述分布是否对称。正值表示右侧尾部较长，负值表示左侧较长。有效值不足 3 个时返回 NULL，全部值相同时为 NaN。

`SELECT round(skewness(x),4) FROM (VALUES 1,1,4) t(x)` 得到 `0.7071`。

### `kurtosis`

<!-- doc:function -->

`kurtosis(bigint) → double`、`kurtosis(double) → double`

超额峰度的样本估计，正态分布对应 0，正值表示尾部更重。有效值不足 4 个时返回 NULL，全部值相同时为 NaN。

`SELECT round(kurtosis(x),4) FROM (VALUES 1,2,3,4) t(x)` 得到 `-1.2`。

### `regr_slope`

<!-- doc:function -->

`regr_slope(double, double) → double`、`regr_slope(real, real) → real`

按最小二乘法拟合直线，返回斜率。参数次序为因变量 y、自变量 x，颠倒后得到另一条直线。有效对不足两个或全部 x 相同时返回 NULL。

`SELECT round(regr_slope(y,x),4) FROM (VALUES (5e0,1e0),(7e0,2e0),(9e0,3e0)) t(y,x)` 得到 `2`。

### `regr_intercept`

<!-- doc:function -->

`regr_intercept(double, double) → double`、`regr_intercept(real, real) → real`

返回同一条拟合直线的截距，即 x 为 0 时的估计值。参数次序和返回 NULL 的条件与 [regr_slope](#regr_slope) 相同。

`SELECT round(regr_intercept(y,x),4) FROM (VALUES (5e0,1e0),(7e0,2e0),(9e0,3e0)) t(y,x)` 得到 `3`。

## 近似聚合逐项查阅

估算结果用于描述分布。下面检查范围、类型和结果形状，精确结算时应另行核对原始数据。

### `approx_distinct`

<!-- doc:function -->

`approx_distinct(T) → bigint`、`approx_distinct(T, double) → bigint`、`approx_distinct(boolean) → bigint`、`approx_distinct(boolean, double) → bigint`、`approx_distinct(unknown) → bigint`、`approx_distinct(unknown, double) → bigint`

估计不同非空值数量，可选第二项指定最大标准误差，允许 0.0040625 至 0.26。这是统计误差指标，单次结果未必落在相同比例以内。全空为 0。

`SELECT approx_distinct(x) FROM (VALUES CAST(NULL AS BIGINT)) t(x)` 得到 `0`。

### `approx_set`

<!-- doc:function -->

`approx_set(bigint) → HyperLogLog`、`approx_set(double) → HyperLogLog`、`approx_set(varchar(x)) → HyperLogLog`

把非空值加入包含 4096 个桶的摘要。没有输入或输入全为 NULL 时返回 NULL。需要合并多天的数据时，先统一各天的输入类型，同一个数用 BIGINT 和 DOUBLE 构造的摘要可能产生不同的哈希值。

`SELECT cardinality(approx_set(x)) FROM (VALUES 7,7,11,NULL) t(x)` 得到 `2`。

### `empty_approx_set`

<!-- doc:function -->

`empty_approx_set() → HyperLogLog`

构造一个没有成员的摘要。可用 `coalesce(approx_set(x), empty_approx_set())` 让没有有效输入的组得到空摘要。

`SELECT cardinality(empty_approx_set())` 得到 `0`。

### `merge`

<!-- doc:function -->

`merge(HyperLogLog) → HyperLogLog`

合并每个非空摘要。全为 NULL 或没有输入时返回 NULL。第一天有访客 7，第二天有访客 7 和 11。合并后的访客数估计为 2，两天都出现的访客 7 只计一次。

保存后需要将字节显式转回 HyperLogLog，见[按日保存和恢复摘要](#按日保存和恢复摘要)。损坏的摘要可能在 `cardinality` 或 `merge` 读取时才报错。

用 `merge(qdigest(V)) → qdigest(V)` 合并相同参数类型的分位摘要。所有输入应使用相同的精度和衰减率。没有非空输入时返回 NULL。可以按天保存分位摘要，再按周合并并求中位数。这样每条原始记录仍按自己的权重参与计算。

用 `merge(tdigest) → tdigest` 合并分组构建的 TDigest。合并会跳过 NULL，所有输入都为 NULL 时返回 NULL。分组方式和合并顺序可能影响近似值。

### 按日保存和恢复摘要

第一天访客 7 用时 30 秒，第二天访客 7 和 11 分别用时 10 和 20 秒。下面只在查询中把每天的四份摘要转成字节再恢复，不需要外部表。

<!-- example:restore-sketches -->

```sql
SELECT cardinality(merge(CAST(h AS HyperLogLog))) AS visitors,
       value_at_quantile(merge(CAST(q AS qdigest(bigint))), 1e0) AS slowest,
       value_at_quantile(merge(CAST(t AS tdigest)), 0e0) AS fastest,
       cardinality(merge_set_digest(CAST(s AS SetDigest))) AS members
FROM (
    SELECT d, CAST(approx_set(visitor) AS VARBINARY) AS h,
           CAST(qdigest_agg(CAST(seconds_used AS BIGINT)) AS VARBINARY) AS q,
           CAST(tdigest_agg(CAST(seconds_used AS DOUBLE)) AS VARBINARY) AS t,
           CAST(make_set_digest(visitor) AS VARBINARY) AS s
    FROM (VALUES (1,7,30), (2,7,10), (2,11,20)) v(d,visitor,seconds_used)
    GROUP BY d
) daily;
```

预期依次为 2、30、10.0、2，类型为 BIGINT、BIGINT、DOUBLE、BIGINT。第 1 和第 4 列都只计一次访客 7。第 2 和第 3 列分别核对这三笔访问的最高和最低用时。换成大样本的中间分位时，不应要求两种算法精确相等。

**验证实际写入。** 只在自己独占的[可写 REST Schema](../connectors/iceberg/data-types.md) 中操作。把 `demo_shop` 换成该 Schema，先确认下面的表名尚未使用。只演示访客摘要，另三种也必须各自用自己的算法和参数读回。

```sql
CREATE TABLE lake.demo_shop.daily_hll (d INTEGER, sketch VARBINARY)
WITH (format_version = 3);
INSERT INTO lake.demo_shop.daily_hll
SELECT d, CAST(approx_set(visitor) AS VARBINARY)
FROM (VALUES (1,7), (2,7), (2,11)) v(d,visitor)
GROUP BY d;
SELECT d, typeof(sketch), cardinality(CAST(sketch AS HyperLogLog))
FROM lake.demo_shop.daily_hll ORDER BY d;
SELECT cardinality(merge(CAST(sketch AS HyperLogLog))) AS combined
FROM lake.demo_shop.daily_hll;
```

按日回读应为 `(1,varbinary,1)` 和 `(2,varbinary,2)`，合并后为 2。直接调用 `merge(sketch)` 找不到适用重载。核对写入和两次读回的结果，确认表仍由本次演练独占后，执行 `DROP TABLE lake.demo_shop.daily_hll` 清理。若提交结果未知，暂停重试和清理，先[核对发布结果](../connectors/iceberg/lake-publication.md#不确定提交)。

**空输入和坏字节。** 四种构造聚合遇到全 NULL 或空输入均返回 NULL。`empty_approx_set()` 则是可以取基数 0 的空摘要。下面三项可在无湖环境中一起核对。

```sql
SELECT cardinality(approx_set(CAST(NULL AS BIGINT))),
       cardinality(empty_approx_set()),
       TRY_CAST(X'00' AS tdigest);
```

结果为 NULL、0、NULL。TDigest 在转换时就检查格式。HyperLogLog、QDigest、SetDigest 的字节转换会保留原数据，损坏可能到使用时才暴露。例如单独执行 `SELECT cardinality(TRY_CAST(X'FF' AS HyperLogLog))` 仍会失败。不要把转换成功当作完整性校验，也不要在恢复失败时用 0 替代。

### `make_set_digest`

<!-- doc:function -->

`make_set_digest(x) → SetDigest`

把一组值汇总为集合摘要。可用整数、REAL、精度不超过 18 的 DECIMAL、字符串、VARBINARY、UUID 和 DATE 等。DOUBLE、BOOLEAN 和 ARRAY 没有对应实现。NULL 行不参与统计。没有有效输入时返回 NULL。

默认保留按有符号整数升序排列的前 8,192 个不同哈希值，同时维护一份 HyperLogLog。样本未满时，`cardinality(d)` 返回保留的键数。样本达到上限后，即使刚好有 8,192 个键，也会返回估计数。

```sql
WITH daily(day, id) AS (VALUES (1, 7), (1, 7), (2, 7), (2, 11)),
     sketches AS (SELECT day, make_set_digest(id) AS d FROM daily GROUP BY day)
SELECT cardinality(merge_set_digest(d)) AS users FROM sketches;
```

用户 7 在两天都出现，合并后有 2 位不同用户。要保存摘要，显式转为 VARBINARY，再用 `CAST(raw AS SetDigest)` 恢复。两种转换都保留原字节，使用摘要时才检查内容。需要单独的基数摘要时可以用 `CAST(d AS HyperLogLog)`，这一步只提取内嵌部分。

### `merge_set_digest`

<!-- doc:function -->

`merge_set_digest(SetDigest) → SetDigest`

合并各份摘要，累加相同哈希值的出现次数。首个非空摘要决定样本容量。使用相同容量和相同 HyperLogLog 精度的输入可以避免因容量不同而额外丢弃样本。所有输入均为 NULL 时结果为 NULL。

### `hash_counts`

<!-- doc:function -->

`hash_counts(SetDigest) → map(bigint, smallint)`

查看保留下来的哈希值和出现次数。单个计数最多为 32,767。键是哈希值，无法据此恢复原值。上例中用户 7 对应的键计数为 3，用户 11 对应的键计数为 1。

### `intersection_cardinality`

<!-- doc:function -->

`intersection_cardinality(SetDigest, SetDigest) → bigint`

两个样本都未满时直接统计共有哈希值。否则用相似度和合并后的基数估算，结果最多为较小一方的基数。

### `jaccard_index`

<!-- doc:function -->

`jaccard_index(SetDigest, SetDigest) → double`

估算两个集合的相似度。按有符号键顺序查看样本并集，取键数较少一方的样本长度，计算其中两侧共有的比例。即使小集合也采用这一规则。任一有效样本的键数为零时结果为 NaN。

```sql
WITH a AS (SELECT make_set_digest(x) AS d FROM (VALUES 1, 2) t(x)),
     b AS (SELECT make_set_digest(x) AS d FROM (VALUES 2, 3) t(x))
SELECT intersection_cardinality(a.d, b.d), jaccard_index(a.d, b.d)
FROM a CROSS JOIN b;
```

### `tdigest_agg`

<!-- doc:function -->

`tdigest_agg(x[, weight]) → tdigest`

汇总 DOUBLE 样本，供后续分位查询和合并使用。样本必须有限。默认权重为 1，显式权重须有限且至少为 1，可以有小数。任一参数为 NULL 时跳过该行。没有有效输入时返回 NULL。

```sql
WITH sample AS (
    SELECT tdigest_agg(x, 1.5e0) AS d
    FROM (VALUES 3e0, 7e0) t(x)
)
SELECT value_at_quantile(d, 0.6875e0),
       values_at_quantiles(d, ARRAY[0.5e0, 0.6875e0])
FROM sample;
```

单查返回 `7.0`，批量查询返回 `[5.0,6.5]`。批量查询从中位点开始，沿同一组质心继续插值，第二个分位的结果可以与单独查询不同。

保存到 Iceberg 时显式转为 VARBINARY，读回后用 `CAST(sketch AS tdigest)` 恢复。转换时检查摘要格式，截断输入会报错。需要把格式错误转为 NULL 时使用 `TRY_CAST(sketch AS tdigest)`。直接查询摘要时，HTTP 客户端收到带类型的 Base64 字节。

### `qdigest_agg`

<!-- doc:function -->

`qdigest_agg(x[, weight[, accuracy]]) → qdigest(V)`

输入类型 V 支持 BIGINT、REAL 和 DOUBLE。整数输入可提升为 BIGINT，DECIMAL 输入会转成 REAL。需要保留大整数精度时应直接用 BIGINT。权重为正 BIGINT，默认 1。误差上限为大于 0 且小于 1 的 DOUBLE，默认 0.01，同一组内应保持一致。任一参数为 NULL 时跳过该行。没有有效行时返回 NULL。

```sql
WITH sample(x, w) AS (VALUES (2, 1), (7, 1), (9, 3)),
     summary AS (SELECT qdigest_agg(x, w) AS d FROM sample)
SELECT value_at_quantile(d, 0.5e0) AS median,
       values_at_quantiles(d, ARRAY[1e0, 0e0, 0.5e0]) AS quantiles,
       quantile_at_value(d, BIGINT '7') AS below_seven
FROM summary;
```

按权重展开，这组数据为 2、7、9、9、9。上面的查询返回 9、`[9,2,9]` 和 0.2。大样本经过压缩后，结果允许在指定的秩误差内变化。

跨查询保存时用 `CAST(d AS VARBINARY)` 写入 Iceberg，读取时用 `CAST(sketch AS qdigest(bigint))` 恢复原类型。三个域的字节不记录参数类型，写入方要保留该信息。显式转换保留字节，合并或查询时才检查摘要内容。直接投影时，HTTP 结果保留参数类型并以 Base64 传输字节。摘要不能作分组、去重或排序键。

### `value_at_quantile`

<!-- doc:function -->

`value_at_quantile(qdigest(V), double) → V`

按给定分位查找近似值。QDigest 的分位须在闭区间 [0, 1] 内。NaN 和越界值都会报错。`TRY` 不会屏蔽分位越界或摘要解码失败。

`value_at_quantile(tdigest, double) → double`

返回近似分位值。建议使用 [0, 1] 内的有限分位。越界报错，外层 `TRY` 不能捕获。NaN 会进入插值计算，结果取决于摘要中的质心。

### `values_at_quantiles`

<!-- doc:function -->

`values_at_quantiles(qdigest(V), array(double)) → array(V)`

按数组顺序查找多个分位。允许降序和重复，保持原位置。数组中单个 NULL 按分位 0 查询。整个数组为 NULL 时返回 NULL。空数组仍会检查摘要能否解码。

`values_at_quantiles(tdigest, array(double)) → array(double)`

按非递减顺序一次查询多个分位，允许重复。负零排在正零前，NaN 排在所有数字后。数组内的 NULL 按分位 0 查询。先检查整行顺序，再检查范围。降序错误可用 `TRY` 转为 NULL。顺序合法但分位越界时，`TRY` 仍会报错。

### `quantile_at_value`

<!-- doc:function -->

`quantile_at_value(qdigest(V), V) → double`

估算严格低于给定值的权重占比。上例中只有 2 小于 7，计入的权重为 1，总权重为 5。查询值超出摘要范围或摘要为空时返回 NULL。

### `numeric_histogram`

<!-- doc:function -->

`numeric_histogram(buckets, x[, weight]) → map(real, real)` 或 `map(double, double)`

把数值分到至多 `buckets` 个桶中。每个键表示桶中心，值表示该桶的权重之和。REAL 输入返回 REAL 键和值，DOUBLE 输入返回 DOUBLE 键和值。建议整组使用同一个 BIGINT 桶数，至少为 2。可选的 DOUBLE 权重默认为 1。任一参数为 NULL 时跳过该行。没有有效输入时返回 NULL。

```sql
SELECT element_at(numeric_histogram(2, x, w), 7e0) AS weight
FROM (VALUES (7e0, 0.5e0), (7e0, 2e0)) AS t(x, w);
```

两条观测落在同一中心，查询返回 `2.5`。零权重和负权重也参与计算。需要合并相邻桶时，权重抵消可能产生非有限的中心或导致计算失败。

直方图是近似结果。分片和合并顺序会影响桶中心。累计窗口从上一帧已经压缩的桶继续计算。即使看到相同的原始行，它也可能与一次性分组的结果不同。

### `approx_most_frequent`

<!-- doc:function -->

`approx_most_frequent(bigint, bigint, bigint) → map(bigint,bigint)`、`approx_most_frequent(bigint, varchar, bigint) → map(varchar,bigint)`

依次指定返回桶数、值和跟踪容量。桶数至少为 2，容量至少为 1，均不超过 2147483647。用较大的跟踪容量保留更多候选。结果为值到估计次数的映射。

`SELECT cardinality(approx_most_frequent(2,x,10)) <= 2 FROM (VALUES 'a','a','b','c') t(x)` 得到 `true`。

### `approx_percentile`

<!-- doc:function -->

`approx_percentile(bigint, array(double)) → array(bigint)`、`approx_percentile(bigint, double) → bigint`、`approx_percentile(bigint, double, array(double)) → array(bigint)`、`approx_percentile(bigint, double, double) → bigint`、`approx_percentile(double, array(double)) → array(double)`、`approx_percentile(double, double) → double`、`approx_percentile(double, double, array(double)) → array(double)`、`approx_percentile(double, double, double) → double`、`approx_percentile(real, array(double)) → array(real)`、`approx_percentile(real, double) → real`、`approx_percentile(real, double, array(double)) → array(real)`、`approx_percentile(real, double, double) → real`

值可以是 BIGINT、REAL 或 DOUBLE。每种值对应下表四种形态，分位点 p 和权重 w 均为 DOUBLE。无有效值时为 NULL。

`SELECT approx_percentile(x,0.5e0) BETWEEN 1 AND 9 FROM (VALUES BIGINT '1', BIGINT '7', BIGINT '9') t(x)` 得到 `true`。

| 调用 | 读法 | 返回类型 |
|---|---|---|
| `approx_percentile(x,p)` | 每行等权，取一个分位点 | x 的类型 |
| `approx_percentile(x,ps)` | 每行等权，按 ps 顺序取多个分位点 | x 的类型组成的数组 |
| `approx_percentile(x,w,p)` | 先传行权重再传分位点 | x 的类型 |
| `approx_percentile(x,w,ps)` | 行权重与分位点数组同时使用 | x 的类型组成的数组 |

分位点在闭区间 [0,1] 内，组内使用同一个分位点或同一组分位点。权重必须有限且至少是 1，可以是 1.5。0.5 作为权重会失败，作为分位点则表示中位数。给出有限的观测值，排除缺失观测和缺失权重后再计算。

```sql
WITH t(x,w) AS (VALUES (BIGINT '1',1e0),(BIGINT '7',3e0),(BIGINT '9',1e0))
SELECT approx_percentile(x,w,ARRAY[1e0,0e0,0.5e0]) FROM t;
```

检查三项依次对应高端、低端、中间位置。结果保留传参顺序，第三项应落在前两项之间。测试精度时使用业务允许的误差，避免把小样本的具体中位数写成通用保证。
