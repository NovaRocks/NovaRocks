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

# V3 列默认值

[操作与版本](README.md) · [列类型](data-types.md) · [新增列](schema-evolution.md)

旧数据文件缺少新列时，按列的 `initial-default` 读取。后续写入显式列清单但省略该列时，使用 `write-default`。显式写入 SQL NULL 会保留这个空值，前提是列允许为空。

## 比较三次写入

在可写 REST Catalog 的新 Schema 中操作，替换 `demo_shop` 并确认不存在同名表。

```sql
CREATE TABLE lake.demo_shop.t (
  id BIGINT, v VARCHAR DEFAULT 'new'
) WITH (format_version = 3);
INSERT INTO lake.demo_shop.t (id) VALUES (1);
ALTER TABLE lake.demo_shop.t ADD COLUMN region VARCHAR DEFAULT 'CN';
INSERT INTO lake.demo_shop.t (id, v) VALUES (2, NULL);
INSERT INTO lake.demo_shop.t VALUES (3, 'shipped', NULL);
SELECT id, v, region FROM lake.demo_shop.t ORDER BY id;
```

| id | v | region | 原因 |
|---:|---|---|---|
| 1 | new | CN | 省略 v，旧文件还没有 region，读取时补 CN |
| 2 | NULL | CN | v 显式给空，写入没有指定 region |
| 3 | shipped | NULL | 按全表列顺序写入，region 显式给空 |

更新前后可用 `SHOW CREATE TABLE` 对照列顺序和默认值，输出的语句可以重新执行。以后即使增加列，明确列清单也能表达哪些列使用默认值。

## 失败条件

| 输入 | 结果和处理 |
|---|---|
| `INSERT INTO lake.demo_shop.t VALUES (4)` | 全列写入缺两个值。需要默认值时写 `INSERT INTO lake.demo_shop.t (id) VALUES (4)` |
| V1 或 V2 的任何默认值，包括 `DEFAULT NULL` | 报 `NOT_SUPPORTED`。需要默认值时先选 V3 |
| V3 的 `DEFAULT NULL` | 可空列可显式声明空值。无法满足必填列的非空要求 |
| `DEFAULT CURRENT_TIMESTAMP`、函数调用或其他列的表达式 | 此处只接收字面量。需要当前时间时在写入查询中计算，明确目标列的精度和时区 |
| `ALTER COLUMN … SET DEFAULT`、`DROP DEFAULT` | 当前不支持。在 CREATE TABLE 或 ADD COLUMN 时给出与列类型匹配的字面量 |

## 字面量的写法

`CREATE TABLE` 和 `ALTER TABLE … ADD COLUMN` 使用同一套规则。

| 列类型 | 可用的写法 |
|---|---|
| `BOOLEAN` | `TRUE`、`FALSE` |
| `TINYINT`、`SMALLINT`、`INTEGER`、`BIGINT` | 整数，例如 `7`、`-3` |
| `REAL`、`DOUBLE` | 数字、`REAL '1.5'`、`DOUBLE '1.5'`，或内容为数字的字符串 |
| `DECIMAL` | 小数、`DECIMAL '1.50'`，或内容为小数的字符串。小数位数须与列相同，列没有小数位时也可写整数 |
| `VARCHAR`、`CHAR` | 字符串 |
| `DATE` | `DATE '2024-01-01'` |
| `TIME` | `TIME '01:02:03'` |
| `TIMESTAMP` | `TIMESTAMP '2024-01-01 00:00:00'` |
| `TIMESTAMP WITH TIME ZONE` | 带时区的 `TIMESTAMP '2024-01-01 00:00:00 UTC'`，按时刻保存，读回时区为 UTC |
| `UUID` | `UUID '00112233-4455-6677-8899-aabbccddeeff'` |
| `VARBINARY` | `X'00FF'` |

日期、时间、UUID 和二进制列不接受普通字符串。`DATE '2024-1-1'`、`TIME '1:02:03'`、`TIMESTAMP '2024-01-01'`、`0x1F` 和 `1_000` 也可以使用。

- 值放不进列时，报 `INVALID_DEFAULT_COLUMN_VALUE`。例如 `DECIMAL(3,1) DEFAULT 99.96`、`DATE DEFAULT 'abc'`、`TINYINT DEFAULT 200`。
- 值可以转换，但写法不属于该列类型时，报 `INVALID_ARGUMENTS`。例如 `INTEGER DEFAULT '7'`、`DATE DEFAULT '2024-01-01'`、`DECIMAL(3,1) DEFAULT 1.55`。`NaN` 和无穷大也报这个错误。
- 时间戳的小数位数不能超过列实际存储的精度，末尾多出的 0 除外。声明为 `TIMESTAMP(3)` 的列按六位存储，因此 `TIMESTAMP '2024-01-01 00:00:00.123456'` 会保留六位。`TIME` 超过六位的部分直接截掉。
- 按纳秒存储的列（V3 的 `TIMESTAMP(7)` 及更高精度，含带时区类型）不支持默认值，报 `NOT_SUPPORTED`。带时区的默认值早于 1970 年且含小数秒时也不支持。
- 数组、MAP 和 ROW 没有可用的字面量。其他引擎写入的空数组和空 MAP 默认值可以正常读取，`SHOW CREATE TABLE` 不显示它们。
- 向 ROW 列添加子字段时，`DEFAULT` 不生效，旧行读到 NULL。

完成后只删除本例创建的表。

```sql
DROP TABLE lake.demo_shop.t;
```

[在同一批订单上核对初始值、写入值和改型限制](schema-evolution.md#新旧文件同读)。拓宽列类型时，初始默认值和写入默认值分别转换。
