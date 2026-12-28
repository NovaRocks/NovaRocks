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

# Iceberg 列类型与 SQL 类型

[操作与版本](README.md) · [SQL 字面量](../../sql-language/types.md) · [字段演进](schema-evolution.md)

建表时写 SQL 类型。读回时以 `SHOW CREATE TABLE` 和 `typeof` 为准。SQL 表达式能够生成某个值，还要核对 Connector 是否能为它建列、编码数据并写入目标表。

## 常用类型

| Iceberg 列 | 建表时使用 | 读写注意事项 |
|---|---|---|
| boolean | `BOOLEAN` | NULL 与 false 分开处理 |
| int、long | `INTEGER`、`BIGINT` | 顶层 `TINYINT`、`SMALLINT` 通过字段 ID 保留声明 |
| float、double | `REAL`、`DOUBLE` | `FLOAT` 在 SQL 建表时返回 `TYPE_NOT_FOUND` |
| decimal | `DECIMAL(p,s)` | 先核对精度与小数位，再写入金额 |
| string、binary | `VARCHAR`、`VARBINARY` | `STRING` 和 `BINARY` 不能直接用作建表类型。二进制字面量可写 `X'4142'` |
| date、time | `DATE`、`TIME(6)` | Iceberg TIME 保存日内时间。不能直接建 `TIME WITH TIME ZONE` 或 INTERVAL 列 |
| timestamp、timestamptz | `TIMESTAMP(6)`、`TIMESTAMP(6) WITH TIME ZONE` | 分别表示当地时间和绝对时刻。带时区值写入后可按 UTC 显示，不保留原时区名称 |
| struct、list、map | `ROW`、`ARRAY`、`MAP` | 按结构和字段类型逐层匹配。嵌套字段演进另有约束 |

以下例子需要可写的 [Iceberg REST Catalog](catalog.md)。先创建一个独占 Schema，把 `demo_shop` 替换为它的名字。两张表都使用新名称。

```sql
CREATE TABLE lake.demo_shop.supply (
  id INTEGER, b VARBINARY, tags ARRAY(INTEGER),
  attrs MAP(VARCHAR,VARCHAR), profile ROW(k INTEGER)
) WITH (format_version = 3);
INSERT INTO lake.demo_shop.supply
VALUES (1, X'41', ARRAY[1,2], map(ARRAY['a'],ARRAY['b']),
        CAST(ROW(3) AS ROW(k INTEGER)));
SELECT id, to_hex(b), tags[1], element_at(attrs,'a'), profile.k
FROM lake.demo_shop.supply;
```

得到 1、41、1、b、3。`to_hex` 把字节显示成十六进制。数组下标从 1 开始，ROW 使用命名字段。

HyperLogLog、QDigest、TDigest、SetDigest 可用于 SQL 表达式，不能直接声明为同名 Iceberg 列。保存时显式转成 VARBINARY，读取时按原摘要类型和参数恢复，参见[按日保存和恢复摘要](../../functions/statistics.md#按日保存和恢复摘要)。

## 顶层窄整数

NovaRocks 把顶层 `TINYINT` 和 `SMALLINT` 存为 Iceberg `int`，并在表属性 `novarocks.nominal-types.v1` 中按字段 ID 记录类型。改名保留原声明，删除后新建的同名列按新 ID 解释。没有声明的 `int` 按 `INTEGER` 读取。

声明无效时，直接查看表定义可以得到具体原因。`information_schema.columns` 和 `system.jdbc.columns` 可能省略整张表。请勿手工修改类型属性。

## 微秒与纳秒

V3 表可使用 `timestamp_ns` 与 `timestamptz_ns`。在 SQL 中声明精度 9。下例将读回的值转成字符，避免客户端对时间列的显示精度影响判断。

```sql
CREATE TABLE lake.demo_shop.events (
  id BIGINT, ts TIMESTAMP(9), tz TIMESTAMP(9) WITH TIME ZONE
) WITH (format_version = 3);
INSERT INTO lake.demo_shop.events VALUES (
  1, TIMESTAMP '2024-02-29 12:00:00.123456789',
  TIMESTAMP '2024-02-29 12:00:00.123456789 UTC'
);
SELECT id, typeof(ts), typeof(tz), CAST(ts AS VARCHAR), CAST(tz AS VARCHAR)
FROM lake.demo_shop.events;
```

类型分别是 `timestamp(9)` 和 `timestamp(9) with time zone`。两个值都保留 123456789，最后一列还有 UTC。V2 表即使声明 `TIMESTAMP(9)`，`SHOW CREATE TABLE` 也会显示 `TIMESTAMP(6)`。V3 声明 `TIMESTAMP(12)` 时目标列回读为 `TIMESTAMP(9)`。迁移前用真实尾数验证精度，不能凭建表成功推断存储精度。

## 读得到的类型能写回吗

先保存源表的 schema、字段 ID、必填标记和小数位数，再看 `SHOW CREATE TABLE` 和 `typeof`。下表按方向区分。写入现有列还受目标表版本、嵌套子字段及本句操作限制。

| 源列与查询结果 | 用 SQL 新建列 | 赋值给已有列时怎么查 |
|---|---|---|
| decimal(p,s) → DECIMAL(p,s) | 精度最多 38，指定相同小数位 | 先 CAST 到目标类型并比较原值，留意进位溢出。跨精度演练见[字段演进](schema-evolution.md#新旧文件同读) |
| time、timestamp → 微秒时间，timestamptz → 带时区的时刻 | TIME(6)、TIMESTAMP(6)，按需带时区的时间戳 | 分别对照钟面和 UTC 时刻。纳秒时间戳另按上节核对版本与尾数 |
| binary、fixed[N] → 二进制值 | VARBINARY 建变长列 | 外部定长列须保留原宽度。用 `length` 查字节数，`to_hex` 查内容。长度不符会拒绝，不做截断或补零 |
| uuid → UUID | 不支持创建 | 不能拿 UUID 表达式的成功转换推断普通数据写入可用 |
| variant → 顶层 VARIANT | 不支持新建或新增列 | 不写出 Variant 数据文件。外部读取另查[统计限制](variant.md#manifest-统计限制) |
| struct、list、map → ROW、ARRAY、MAP | 按字段、元素、键值指定类型 | 区分父结构为空、子字段为空和空集合。不可空的可达字段仍需非空，参见[写入约束](dml.md#赋值类型与必填约束)和[改键值类型](schema-evolution.md#改变映射的键和值) |

外部列的依据是仓库中的 [定长写入样本](../../../../../../tests/sql/correctness/iceberg-compatibility/sql/spark_fixed_width_writes.sql)和 [UUID 拒绝样本](../../../../../../tests/sql/correctness/iceberg-compatibility/sql/java_uuid_write_rejected.sql)。[样本配方](../../../../../../tests/sql/fixtures/iceberg-variant/README.md)使用 Spark 3.5 系列和 Iceberg Java 1.11.0。核实实际写入方版本和原表声明后再比较，这些文件无法通过把示例列改名为 VARBINARY 来重建。

## 外部列和建表限制

- 外部 `uuid` 列可以读取。SQL 表达式支持 `CAST(... AS UUID)` 和 `uuid()`，但 Iceberg 建 UUID 列会被拒绝。不要自行改成 16 字节写回。外部定长 `fixed[N]` 与 uuid 有不同的类型标记，`FIXED(N)` 也不能用作 SQL 建表语法。
- 目标表任意层级含 uuid 时，INSERT、UPDATE、MERGE 和需要重写数据的 OPTIMIZE 会受限。位置删除、删除向量、TRUNCATE 和已有文件登记分别按各自的条件判断。
- [VARIANT](variant.md) 支持外部表的顶层投影。嵌套、写入与 manifest 统计有额外限制。没有通用的 UNKNOWN、GEOMETRY 或 GEOGRAPHY 建表及查询函数支持，迁移前要在源端选择可读表示并保留原始语义。
- [默认值](default-values.md)是列定义的一部分。新增带默认值的列时，用旧文件和新写入各验证一次。

确认对象归本次实验所有后清理。

```sql
DROP TABLE lake.demo_shop.events;
DROP TABLE lake.demo_shop.supply;
```

按[订单结算月对照](../../functions/datetime.md#比较-utc-分区与上海营业月)比较同一日分区中相差一微秒的两笔订单。
