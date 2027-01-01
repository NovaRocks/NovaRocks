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

# Variant 类型（V3）

[Iceberg 操作与版本](README.md) · [排查统计读取失败](#manifest-统计限制) · [用户手册](../../README.md)

Iceberg `variant` 是逻辑类型。NovaRocks 读取其他引擎写出的 Variant，包括未 shred 的 `metadata/value` group 与包含 `typed_value` 的 shredded group；Connector 在读取边界合并为执行层的 `LargeBinary` 值。普通 `STRUCT<metadata BINARY, value BINARY>` 仍按 STRUCT 读取，字段名与物理形状不赋予 Variant 语义。

| 操作 | 支持边界 |
| --- | --- |
| 顶层 Variant 读取与表达式求值 | 支持；受下文 manifest 统计限制 |
| ROW 字段、ARRAY 元素、MAP 值 | 支持嵌套读写。父结构为 NULL 和某个成员为 NULL 可以区分 |
| CREATE / ALTER ADD | 在 V3 表中声明 VARIANT。默认格式 V2 不能建这种列 |
| INSERT / UPDATE / MERGE / OPTIMIZE | 写出未拆列的 Variant。改写未赋值的列保留原值 |
| CTAS / CREATE TABLE LIKE | 目标表指定 `WITH (format_version = 3)`。物化视图另按存储表限制检查 |
| 已有表的普通 schema 修改 | 普通 ADD、rename / comment / drop / reorder 等保留；已有 Variant 同类型 MODIFY 沿原 no-op 规则 |
| `add_files` | 规划准入目标为 v1/v2，含 Variant 的 v3 表不准入 |
| DELETE | v3 部分覆盖写 DV，完整覆盖逻辑移除数据文件及独占旧位置删除项；不因表内存在普通 Variant 列而拒绝 |
| TRUNCATE | 不写出 Variant 数据文件，沿原有元数据操作路径执行 |
| `add_equality_delete`（仅启用开发控制的构建） | 等值键不能是 Variant。其他列可以包含 Variant。正式构建的[等值删除](deletion-vectors.md)仅支持读取。 |
| shredding 写入与属性 | 不支持；CREATE / CTAS / ALTER SET 拒绝 `write.parquet.variant-shredding.` 前缀 |
| Variant 在 partition spec / sort order / equality_ids | 不支持 |
| Variant predicate pushdown 到 Parquet | 不支持；表达式在执行侧求值 |

## 读取与表达式

```sql
SELECT id, TRY(CAST(payload['user']['id'] AS BIGINT)) AS uid
FROM t
WHERE id < 1000;
```

字符串下标查对象成员，整数下标从 1 开始访问数组。缺失成员返回 SQL NULL。嵌入的 Variant null 保留为 Variant 值，可用 `variant_is_null(v)` 识别。错误下标和不支持的转换按原行报告。用 `TRY` 捕获下标或转换的行错误，用 `TRY_CAST` 捕获转换自己的行错误。

`CAST(json_value AS VARIANT)` 从 SQL JSON 构造相应的对象、数组或原语。`CAST(text AS VARIANT)` 构造 Variant 字符串。需要解析 JSON 文本时，先把文本解析成 JSON，再转为 VARIANT。`CAST(v AS JSON)` 保留 JSON 可见的结构与数字呈现。Variant 的 SQL 转换与关系键规则见 [ADR-0287](../../../../../adr/ADR-0287-native-variant-value-and-relation-contract.md)。

JSON 整数转成 VARIANT 时保留精确值，范围为 −2¹²⁷ 到 2¹²⁷−1，超出时报 `INVALID_CAST_ARGUMENT`。39 位整数可以转回 VARCHAR、JSON 和 DOUBLE，转 DECIMAL 时因最多 38 位而报错。VARIANT 中绝对值不小于 1E38 的 DOUBLE 不与整数或 DECIMAL 相等，分组时也各成一组。

## Manifest 统计限制

当前 SDK 不能读取其他引擎写入的 Variant 列 bounds。Connector 的本地错误链保留加载失败的原始错误；表的任一历史 schema 出现过 Variant，就追加以下本地诊断：

```text
hint: this table has had Variant columns, and NovaRocks cannot read Variant column statistics written by other engines yet, which may be related (docs/guides/zh/user-guide/connectors/iceberg/variant.md)
```

SQL 客户端接收安全的错误描述，不能依赖这段本地提示。ConnectorUnavailable 在 split 准备阶段投影为 `query.execution.dependency`、`Execution` 和 `reason 4:8`；这个 reason 不专属于 Variant，不能单凭它确定根因。

这条提示只说明表中出现过 Variant，不改变原错误的类别、重试条件或清理结果。按以下顺序排查。

1. 保留原始错误、查询 ID 和出错文件路径。先在报错节点检查存储权限、网络和文件完整性，这些故障也会带上同一提示。
2. 核对当前快照引用的 manifest 和历史 schema。删除当前的 Variant 列不会改写旧 manifest。
3. 如果原始错误确实指向无法解码的 Variant 上下界统计，请使用能读写该表的引擎处理。不要忽略统计错误或跳过失败的文件。

## 写入与改写

在可写的 Iceberg REST Catalog 中，用一张新表比较三种值。

```sql
CREATE TABLE events (id INTEGER, payload VARIANT)
WITH (format_version = 3);
INSERT INTO events VALUES
  (1, CAST(DECIMAL '1.23' AS VARIANT)),
  (2, CAST(JSON 'null' AS VARIANT)),
  (3, NULL);
UPDATE events SET id = 11 WHERE id = 1;
SELECT id, payload IS NULL AS missing, variant_is_null(payload) AS embedded,
       TRY_CAST(payload AS DECIMAL(4,2)) AS price
FROM events ORDER BY id;
DROP TABLE events;
```

第 2 行保留嵌入的 null，`missing` 为 false，`embedded` 为 true。第 3 行的 `missing` 为 true。id 改为 11 的那一行仍能读回金额 1.23。

Parquet 文件的外层组携带字段 ID 和 VARIANT 注解，内部的 `metadata`、`value` 不占用户字段编号，也不作为独立列写入清单统计。已有拆列数据在改写时合并为未拆列格式。需要其他引擎继续维护拆列布局的表，应先核对写入属性。
