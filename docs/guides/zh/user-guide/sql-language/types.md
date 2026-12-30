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

# 字面量、类型与转换

[SQL 语言](README.md) · [条件与比较](predicates.md) · [Iceberg 列类型](../connectors/iceberg/data-types.md)

## 名字与值

```sql
SELECT "Order ID" AS id, 'O''Brien' AS customer
FROM (VALUES 7) AS t("Order ID");
```

结果是 `7` 和 `O'Brien`。双引号把包含空格、保留字或特殊字符的名字括起来。字符串里的单引号写两次。引用三段名的某一段时，分别为那一段加引号，例如 `lake.shop."sales$snapshots"`。`"lake.shop.sales"` 是一个名字。

`FROM lake.shop.sales AS s` 之后，用 `s.amount`。同一层再用 `sales.amount` 可能得到 `COLUMN_NOT_FOUND`。多张表都有 `id` 时分别写 `s.id`、`d.id`。下面的反例可以独立验证别名的作用域，改用 `b.id` 即可读到 1。

```sql
WITH a AS (SELECT 1 AS id) SELECT a.id FROM a AS b;
```

## 数值怎样选类型

```sql
SELECT typeof(1), typeof(1.0), typeof(1e0), typeof('abc');
SELECT 7 / 2, 7 % 2, 7e0 / 2;
```

第一行依次为 `integer`、`decimal(2,1)`、`double`、`varchar(3)`。第二行依次为 3、1、3.5。给已经完成的整数除法加外层 `CAST` 无法找回小数部分。

| 需要 | 类型和范围 | 注意事项 |
|---|---|---|
| 有符号整数 | `TINYINT`、`SMALLINT`、`INTEGER`、`BIGINT` 分别占 8、16、32、64 位 | 按最大可能值选类型，计算中间值也要放得下 |
| 固定小数位 | `DECIMAL(p,s)` 的总位数 p 取 1 至 38，s 取 0 至 p | 最多有 p − s 位整数。省略 s 时取 0，两个参数都省略时为 (38,0) |
| 近似测量 | `REAL`、`DOUBLE` 对应 32、64 位浮点数 | 科学记数法字面量是 DOUBLE。核账时优先明确小数位 |
| 不同精度的数值 | `NUMBER`，例如 `CAST('1.23' AS NUMBER)` | 与 DECIMAL 分别检查函数签名和写入目标，不能据此推断可互换 |

```sql
SELECT CAST(1.255 AS DECIMAL(4,2)),
       TRY_CAST('100.00' AS DECIMAL(4,2)),
       TRY_CAST('bad' AS INTEGER);
```

得到 1.26、NULL、NULL。第二项超过能容纳的两位整数，第三项无法解析。批量导入时保留原始文本，用 `原值 IS NOT NULL AND 转换值 IS NULL` 统计坏值。`DECIMAL(39,0)` 或 `DECIMAL(4,5)` 本身无效，改用 `TRY_CAST` 也要先修正类型声明。

## 文本、字节和结构

```sql
SELECT CAST('A' AS CHAR(4)), CAST('abcd' AS VARCHAR(2)), to_hex(X'4142');
SELECT ARRAY[7,9][1], element_at(ARRAY[7,9], -1),
       element_at(map(ARRAY['a'],ARRAY[2]), 'b');
SELECT CAST(ROW(4, 'sh') AS ROW(id INTEGER, city VARCHAR)).city;
```

- 定长 `CHAR(4)` 在 A 后补三个空格，显式转 `VARCHAR(2)` 只保留 ab。`X'4142'` 是两个字节的 `VARBINARY`，十六进制显示为 4142。文本和字节转换可用 `to_utf8` 与 `from_utf8`。
- `ARRAY` 的第一个位置是 1。第二条得到 7、9 和 NULL。`element_at` 支持从末尾倒数，查不到 MAP 键时返回 NULL。`ARRAY[7][0]` 会报 `INVALID_FUNCTION_ARGUMENT`。
- `ROW` 里各字段可用不同类型。为字段命名后用点号访问，结果为 sh。JSON 文本需要先解析才能当作 JSON 值处理。已有 [VARIANT 列](../connectors/iceberg/variant.md)另有类型和访问限制。
- `UUID` 可从标准文本显式转换，例如 `CAST('00000000-0000-0000-0000-000000000001' AS UUID)`。Iceberg 中直接声明 [UUID 列](../connectors/iceberg/data-types.md#外部列和建表限制)，普通定长字节不会自动解释成 UUID。
- `IPADDRESS` 保存 IPv4 或 IPv6 地址，见 [IP 地址](#ip-地址)。

## 摘要、颜色和路径

想按周统计去重访客时，先确定每日保存的量。相同访客可以出现多天，不能把每天的去重人数直接相加。保留每日的 HyperLogLog，读回后合并再取人数。需要集合交集或分位数时，选择不同的摘要。

| 表达式类型 | 如何构造 | 如何使用 |
|---|---|---|
| `HyperLogLog` | [approx_set](../functions/statistics.md#approx_set)，空集合用 `empty_approx_set()` | `merge` 合并后用 `cardinality` 估计基数 |
| `qdigest(V)` | [qdigest_agg](../functions/statistics.md#qdigest_agg)，V 为 BIGINT、REAL 或 DOUBLE | `merge` 的输入域须一致，`value_at_quantile` 返回 V。声明 `qdigest` 时不能省略参数，也不能写 `qdigest(integer)` |
| `tdigest` | [tdigest_agg](../functions/statistics.md#tdigest_agg)，输入 DOUBLE | `merge` 合并后可查询分位，结果为 DOUBLE |
| `SetDigest` | [make_set_digest](../functions/statistics.md#make_set_digest) | 用 `merge_set_digest` 合并，支持交集估计与相似度。转为 HyperLogLog 后只保留基数摘要 |

这四类摘要不能直接用等号比较，也不能用作去重、分组或排序键。按日期等业务键分组，取出基数或分位值后再比较。直接投影时，[Trino HTTP](../clients/http.md) 在列信息中保留摘要类型，在数据中传输 Base64 编码的字节。需要在 Iceberg 中[按日保存和恢复摘要](../functions/statistics.md#按日保存和恢复摘要)时，显式转换为 VARBINARY，并记录算法和参数类型。相同字节表示不保证同一种含义。

另外两种表达式类型也要区分函数参数、结果列和存储列。

- **Color** 可用 [color](../functions/scalar.md#color) 和 `rgb` 构造。`color('red') = rgb(255,0,0)` 返回 false。HTTP 分别显示 `red` 和 `#ff0000`，一个是有名称的颜色，一个是 RGB。可以判等，不能按颜色值排序，不能用 `CAST('red' AS COLOR)` 代替构造函数。
- **JsonPath** 可写 `CAST('$[0]' AS JsonPath)`，用作 [json_extract_scalar](../functions/json.md#json_extract_scalar) 等函数的参数。不能直接比较、分组、排序或转回 VARCHAR。即使装在数组或行里，也不能把路径本身作为 Trino HTTP 的返回列。需要展示时保留输入路径文本。

`P4HyperLogLog` 仍不可用。迁移 P4 摘要时先核实原始数据能否重建，不要直接把它当成这里的 HyperLogLog。

## IP 地址

访问日志中的 `192.0.2.1` 和 `::ffff:c000:201` 是同一个地址。转成 `IPADDRESS` 后，两种写法相等，会归入同一组，也能互相连接。

```sql
SELECT IPADDRESS '192.0.2.1' = IPADDRESS '::ffff:c000:201',
       CAST(IPADDRESS '2001:0db8:0:0:0:0:0:1' AS VARCHAR),
       contains('192.0.2.0/24', IPADDRESS '192.0.2.255');
```

结果为 true、`2001:db8::1`、true。

- **转换要显式写出。** 文本和 `VARBINARY` 可与 `IPADDRESS` 互转。二进制输入为 4 或 16 字节，转出固定为 16 字节。转成文本时使用不带长度的 `VARCHAR`。地址与文本不能直接比较。
- **只接受地址字面值。** 主机名和格式错误的文本会使 `CAST` 失败，`TRY_CAST` 返回 NULL。转换不查询 DNS。
- **按字节从小到大排序。** IPv4 地址按 IPv4 映射形式参与比较，排在 `::1` 之后、`2001:db8::1` 之前。
- **不能建成表列。** 在 Iceberg 表中保存规范文本或 `VARBINARY`，查询时再转换。

判断地址是否属于某个网段，使用 [contains](../functions/collections.md#contains)。

## 日期、时间和时区

`DATE` 只含日历日期。`TIME` 表示日内时间，`TIME '08:30:00+08:00'` 还带偏移量。`TIMESTAMP` 表示日期和当地钟面时间。需要比较不同时区的同一时刻时，使用 `TIMESTAMP WITH TIME ZONE`。`INTERVAL` 表示间隔，按月和按天移动的结果在月末可能不同。

```sql
SELECT DATE '2024-02-28' + INTERVAL '1' DAY,
       TIMESTAMP '2024-02-29 23:30:00 UTC' AT TIME ZONE 'Asia/Shanghai';
SELECT CAST(TIMESTAMP '2024-02-29 12:34:56.123456' AS VARCHAR),
       typeof(TIMESTAMP '2024-02-29 12:34:56.123456');
```

闰年的 2 月 28 日加一天得到 2 月 29 日。第二个值换到上海时间已经是 3 月 1 日 07:30。按天分组时先选业务时区，再取日期。

第二条查询可以同时检查小数秒和精度，得到 `2024-02-29 12:34:56.123456` 和 `timestamp(6)`。HTTP 客户端未声明 `PARAMETRIC_DATETIME` 时，时间列可能只显示三位小数。核对精度时一并检查客户端能力、表达式类型和写入目标。

## 类型速查

整数上下界是包含端点的。中间结果超出类型范围时，给最外层表达式加转换不能扩大中间值。

| 类型 | 取值与构造 | 比较与转换 |
|---|---|---|
| `BOOLEAN` | TRUE、FALSE 和缺失值 NULL | NULL 参与普通比较会产生未知值。文本转换可用 `TRY_CAST(s AS BOOLEAN)` |
| `TINYINT`、`SMALLINT` | −128 到 127、−32768 到 32767 | 对超范围的整数先判断再缩窄 |
| `INTEGER`、`BIGINT` | −2³¹ 到 2³¹−1、−2⁶³ 到 2⁶³−1 | `2147483648` 会推断成 BIGINT。`BIGINT '2'` 显式指定类型 |
| `DECIMAL(p,s)`、`NUMBER` | 前者用精度和小数位约束金额，后者可从十进制文本构造 | 对照 [转换规则](conversion.md)核算舍入和写入边界 |
| `REAL`、`DOUBLE` | 单精度与双精度，`1e0` 是 DOUBLE | 近似计算不要依靠小数显示位判断精度 |
| `CHAR(n)`、`VARCHAR(n)` | 定长、变长。`CHAR` 省略长度为 1，`VARCHAR` 允许不设长度 | 排查截断和补空格，长度以字符计。字节数用 `length(to_utf8(s))` |
| `VARBINARY`、`UUID` | `X'00AF'`，或 `UUID '00000000-0000-0000-0000-000000000001'` | 前者是原始字节，后者有专用类型。字符串相同不代表重载相同 |
| `IPADDRESS` | `IPADDRESS '192.0.2.1'` 或 `CAST(文本 AS IPADDRESS)` | 按地址值比较、排序和分组，见 [IP 地址](#ip-地址) |
| `DATE`、`TIME(p)`、`TIMESTAMP(p)` | 后两者支持带或不带时区的写法。类型参数 p 的范围为 0 至 12，默认 3 | p 是小数秒位数。显式字面量能保留自己的精度。声明精度不保证所有算子、客户端和文件都能保留它 |
| `INTERVAL` | `INTERVAL '1' MONTH`、`INTERVAL '2' DAY` | 年月按日历计算，日时分秒按对应单位解释，不把一个月固定换算成天 |
| `ARRAY(T)`、`MAP(K,V)`、`ROW(...)` | 同类型元素、有类型的键值、按位置排列的多个字段 | 比较和排序取决于容器及成员是否支持相应操作。对 Map 按键查找，避免依赖打印顺序 |
| `JSON`、`VARIANT` | `JSON 'null'` 是 JSON 值。VARIANT 的读取依赖[表格式与值域](../connectors/iceberg/variant.md) | 提取标量后再比较。SQL NULL、文档中的 null 和缺少字段是不同状态 |
| `unknown` | `typeof(NULL)` 的结果 | 需要确定返回类型时用 `CAST(NULL AS 目标类型)` |

能通过 `typeof(CAST(NULL AS 类型))` 确认类型名，仍应分别查[公开重载](../functions/index.md)及[列映射](../connectors/iceberg/data-types.md)。例如 `IPADDRESS` 可用于表达式，却不能作为 Iceberg 列类型。
