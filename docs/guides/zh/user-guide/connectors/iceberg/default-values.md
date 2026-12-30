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

更新前后可用 `SHOW CREATE TABLE` 对照列顺序。以后即使增加列，明确列清单也能表达哪些列使用默认值。

## 失败条件

| 输入 | 结果和处理 |
|---|---|
| `INSERT INTO lake.demo_shop.t VALUES (4)` | 全列写入缺两个值。需要默认值时写 `INSERT INTO lake.demo_shop.t (id) VALUES (4)` |
| V1 或 V2 非空默认值 | 不支持。需要旧文件回填与非空写入默认值时先选 V3 |
| `DEFAULT NULL` | 可空列可显式声明空值。无法满足必填列的非空要求 |
| `DEFAULT CURRENT_TIMESTAMP`、函数调用或其他列的表达式 | 此处只接收字面量。需要当前时间时在写入查询中计算，明确目标列的精度和时区 |
| `ALTER COLUMN … SET DEFAULT`、`DROP DEFAULT` | 当前不支持。在 CREATE TABLE 或 ADD COLUMN 时给出与列类型匹配的字面量 |

可用布尔、整数、小数、文本、十六进制字节及 UUID 等字面量。例如 `k UUID DEFAULT UUID '00112233-4455-6677-8899-aabbccddeeff'`。值要符合目标类型和范围。完成后只删除本例创建的表。

```sql
DROP TABLE lake.demo_shop.t;
```

[在同一批订单上核对初始值、写入值和改型限制](schema-evolution.md#新旧文件同读)。拓宽列类型时，初始默认值和写入默认值分别转换。
