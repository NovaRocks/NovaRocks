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

# Schema 演进 DDL

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)


下面的片段展示多种选择。`t` 表示已有的测试表，示例使用不同的初始列，按实际结构单独选用。需要连续可执行的例子时，先看[列默认值](default-values.md)和[分区变更](partitioning.md)。

改表前先用 `SHOW CREATE TABLE` 保存定义，记录当前快照，并检查视图、分区、等值删除、必填字段和其他写入方。改表后按旧文件和新文件分别抽样，再核对下游查询。按名称改动时，应保留原字段身份。删除再创建同名列会得到新的字段 ID。

[普通表属性索引](table-property-index.md)列出可声明属性，改变分区和版本时先查对应条目。

## ✅ ADD COLUMN

```sql
ALTER TABLE t ADD COLUMN note VARCHAR;
ALTER TABLE t ADD COLUMN status VARCHAR DEFAULT 'pending';
ALTER TABLE t ADD COLUMN address.zip INTEGER;
ALTER TABLE t ADD COLUMN seq INTEGER FIRST;
ALTER TABLE t ADD COLUMN batch_id INTEGER AFTER seq;
```

新增列可指定 `FIRST` 或 `AFTER`。`ADD COLUMN … BEFORE` 会返回 `SYNTAX_ERROR`，需要插在已有列前可先新增再调用 `move_column`。新列默认可空。V3 例子中 status 的读取初始值和写入默认值都是 pending。嵌套字段路径用点号分段，父字段须为结构类型。不能直接往数组、映射或原始类型下添加字段。

## ✅ DROP COLUMN

```sql
ALTER TABLE t DROP COLUMN c;
ALTER TABLE t DROP COLUMN address.street;
```

删除列会改变表定义。旧数据文件仍可能含有该字段，按新定义读取时不再呈现它。先检查等值删除所用的字段 ID、分区字段和[物化视图依赖](materialized-views.md)。即使允许改表，依赖旧定义的查询也可能失效。不要靠重新添加同名列恢复历史值。

## ✅ RENAME COLUMN

```sql
ALTER TABLE t RENAME COLUMN old_name TO new_name;
ALTER TABLE t RENAME COLUMN address.zip TO postal_code;
```

按 field-id 维系，老 data file 不需要重写。如果新名字与同父级下任何兄弟字段冲突会 reject。

## ✅ ALTER COLUMN … SET DATA TYPE（类型 widening）

按 spec 允许的方向：

| 起点 | 终点 |
| --- | --- |
| `int` | `long` |
| `float` | `double` |
| `decimal(p1, s)` | `decimal(p2, s)` 其中 `p2 > p1`、scale 不变 |
| `date` | `timestamp` |

```sql
ALTER TABLE t ALTER COLUMN c SET DATA TYPE BIGINT;             -- int → long
ALTER TABLE t ALTER COLUMN price SET DATA TYPE DECIMAL(20, 4); -- precision 增加
ALTER TABLE t ALTER COLUMN created_on SET DATA TYPE TIMESTAMP; -- date → timestamp

-- 嵌套 STRUCT 内 widen
ALTER TABLE t ALTER COLUMN address.zip SET DATA TYPE BIGINT;

-- ARRAY 元素 widen
ALTER TABLE t ALTER COLUMN tags.element SET DATA TYPE BIGINT;

```

下列变更会 reject（与 spec 不安全方向一致）：

- 任何 narrow（`long → int` / `double → float` / `decimal` precision 减小 / `timestamp → date`）
- `decimal` scale 改变（含同 precision 异 scale）
- 跨族（`string → binary` / `int → string` / 等等）
- 带时区与不带时区的时间戳互转。先按来源时区显式转换，再写入目标列

> 改类型使用 `ALTER COLUMN … SET DATA TYPE`。需要调整位置时另行调用 `move_column`。

## 改变映射的键和值

在独占 Schema 使用新的 `t`。先保存快照号。本例把值从 INTEGER 改成 BIGINT，再对键做同一变更。最后一次跨类型改动预期失败，请分开执行。

```sql
CREATE TABLE t (id INTEGER, attrs MAP(INTEGER, INTEGER)) WITH (format_version=2);
INSERT INTO t VALUES (1,MAP(ARRAY[1],ARRAY[11]));
SELECT snapshot_id FROM "t$refs";
ALTER TABLE t ALTER COLUMN attrs.value SET DATA TYPE BIGINT;
SHOW CREATE TABLE t;
ALTER TABLE t ALTER COLUMN attrs.key SET DATA TYPE BIGINT;
SHOW CREATE TABLE t;
ALTER TABLE t ALTER COLUMN attrs.key SET DATA TYPE VARCHAR;
SHOW CREATE TABLE t;
SELECT snapshot_id FROM "t$refs";
SELECT id,element_at(attrs, BIGINT '1') FROM t;
```

首次查看定义是 `map(integer, bigint)`，第二次为 `map(bigint, bigint)`。键改成 VARCHAR 返回 `NOT_SUPPORTED`，定义保持第二次的结果。前后数据快照相同，旧文件按新类型读出 (1,11)。如果原键就是 VARCHAR，再指定 VARCHAR 不能证明类型得到拓宽。核对后执行 `DROP TABLE t`。

## ✅ Column reorder

NovaRocks 用 `move_column` 过程调整已有列的位置。

```sql
ALTER TABLE t EXECUTE move_column(column => 'c', position => 'FIRST');
ALTER TABLE t EXECUTE move_column(column => 'c', position => 'AFTER', reference => 'other_col');
ALTER TABLE t EXECUTE move_column(column => 'address.street', position => 'BEFORE', reference => 'address.city');  -- 嵌套同样支持
```

`AFTER` / `BEFORE` 的目标必须与被移动列在同一父级 STRUCT；跨父级引用直接 reject。

## ✅ 设置和解除 NOT NULL（required ↔ optional）

```sql
SELECT count(*) FROM t WHERE c IS NULL;
ALTER TABLE t EXECUTE set_column_not_null(column => 'c');
ALTER TABLE t ALTER COLUMN c DROP NOT NULL;
ALTER TABLE t EXECUTE set_column_not_null(column => 'address.street');
```

确认空值数为 0 并协调其他写入方后，再选择设置非空的语句。该过程不会代替用户扫描旧数据。

- `EXECUTE set_column_not_null` 将可空列设为必填，提交时使用 `novarocks.nullability.attested.` 前缀属性记录声明。
- `DROP NOT NULL`（required → optional）：spec 安全方向，直接 commit
- identifier field（主键）禁止 `DROP NOT NULL`（spec 要求 identifier 必须 required）
- `novarocks.nullability.attested.*` 这一族 property 由 schema 演进路径维护，用户不能直接修改这些属性

## DDL 发布与失败结果

字段、分区、属性和引用变更提交时会核对表身份及相关条件。并发修改导致确定冲突后，先重新获取表定义，再决定是否重新提交。原请求返回结果未知时，先查表定义和历史记录，不能直接重发或删除文件。

部分维护操作可在确定冲突后重新准备，具体范围见[发布与清理](lake-publication.md)。如需了解元数据提交与后续收尾的区别，可阅读 [ADR-0179](../../../../../adr/ADR-0179-iceberg-publication-lifecycle-and-evidence.md)。

## ✅ 修改表属性

下面的示例分别修改和删除额外属性。

```sql
ALTER TABLE t SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['zstd']);
ALTER TABLE t SET PROPERTIES gc_enabled = true, extra_properties = MAP(ARRAY['comment'], ARRAY['hello']);

ALTER TABLE t EXECUTE unset_extra_properties(keys => ARRAY['comment'], if_exists => false);
ALTER TABLE t EXECUTE unset_extra_properties(keys => ARRAY['a', 'b'], if_exists => true);   -- 缺失键静默跳过
```

**Denylist**（写 / 删都拒绝）：

| 类别 | 键 / 前缀 | 原因 |
| --- | --- | --- |
| NovaRocks 私有命名空间 | `novarocks.*`（含未知键） | 留扩展空间，避免用户先占用未来 NovaRocks 内部键 |
| Iceberg 标识 | `format-version` | 不支持直接升级格式版本 |
| Iceberg 标识 | `identifier-field-ids` / `current-schema-id` / `default-spec-id` / `default-sort-order-id` / `last-column-id` / `last-partition-id` / `last-sequence-number` | 引擎内部维护 |

扩展属性的键和值使用字符串。一次操作中不能重复给出同一个键，设置和删除要分开提交。删除不存在的键默认报错，允许缺失时显式写 `if_exists => true`。禁止修改的键会使整条语句被拒绝。

能保存扩展属性只说明元数据接受了键值。实际效果取决于相应读写路径。比如 `commit.retry.num-retries` 只在允许重新准备的提交中起作用，具体条件见[冲突与重新准备](lake-publication.md#冲突与重新准备)。判断压缩方式时还要检查新写出的文件。保留期限、垃圾回收和文件大小请分别核对[维护过程](maintenance.md)的参数和限制。
