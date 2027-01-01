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

表级 `IF EXISTS` 只处理缺表，列级条件只处理相应列的存在性。比如已有 `note VARCHAR` 时，`ADD COLUMN IF NOT EXISTS note BIGINT` 不会修改它的类型。改列名保留字段 ID，表改名 `ALTER TABLE … RENAME TO` 仅支持原生 Glue 的 Iceberg 基表，需先[暂停并发操作](lifecycle.md#交接-glue-基表)。参见[允许的 ALTER TABLE 写法](../../sql-statements/alter-table.md#选择动作)。

并发写入按实际文件的字段 ID 和类型核对新定义。新增允许 NULL 的列时，旧文件可继续使用。原列由 BIGINT 换成数组时，旧文件不能按新定义追加。提交冲突后先核对当前定义和文件，再决定是否重写。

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
| `date` | 仅 V3，允许无时区的 TIMESTAMP(6) 或 TIMESTAMP(9) |

```sql
ALTER TABLE t ALTER COLUMN c SET DATA TYPE BIGINT;             -- int → long
ALTER TABLE t ALTER COLUMN price SET DATA TYPE DECIMAL(20, 4); -- precision 增加
ALTER TABLE t ALTER COLUMN created_on SET DATA TYPE TIMESTAMP(6); -- V3 日期提升到微秒

-- 嵌套 STRUCT 内 widen
ALTER TABLE t ALTER COLUMN address.zip SET DATA TYPE BIGINT;

-- ARRAY 元素 widen
ALTER TABLE t ALTER COLUMN tags.element SET DATA TYPE BIGINT;

```

V3 日期改列保留字段 ID、原快照和旧文件。旧 DATE 实列和日期默认值都按当天零点读取，不受会话时区影响。原 NULL 仍为 NULL。选择纳秒精度前要检查日期范围。例如，2300-01-01 的零点可以用微秒表示，无法用 64 位纳秒表示。超出范围的默认值会导致改列失败，已有文件中的越界值在读取时失败。

改列还要检查当前及历史分区规则。identity 或 bucket 等变换不能直接沿用。按年、月、日分区能保留日期边界，但 Java REST 目录无法把当前的日期分区变换改绑到时间戳。若当前规则仍使用该列，改列会在提交前报不支持。仅历史规则引用该列的年、月、日变换时可以提升，已有文件保留原分区。旧 DATE 清单能提供可换算的统计边界。若外部工具改写了清单头，把列声明为时间戳却仍保留四字节日期边界，读取和 SHOW STATS 会报不支持。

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
ALTER TABLE t SET PROPERTIES compression_codec = 'ZSTD';
ALTER TABLE t SET PROPERTIES gc_enabled = true, extra_properties = MAP(ARRAY['owner.note'], ARRAY['hello']);

ALTER TABLE t EXECUTE unset_extra_properties(keys => ARRAY['owner.note'], if_exists => false);
ALTER TABLE t EXECUTE unset_extra_properties(keys => ARRAY['a', 'b'], if_exists => true);   -- 缺失键静默跳过
```

下列键不能写入，也不能删除。

| 类别 | 键 / 前缀 | 原因 |
| --- | --- | --- |
| NovaRocks 私有命名空间 | `novarocks.*`（含未知键） | 留扩展空间，避免用户先占用未来 NovaRocks 内部键 |
| Iceberg 标识 | `format-version` | 受保护的元数据字段。升级用 [SQL 属性 format_version](format-versions.md#版本升级) |
| Iceberg 标识 | `identifier-field-ids` / `current-schema-id` / `default-spec-id` / `default-sort-order-id` / `last-column-id` / `last-partition-id` / `last-sequence-number` | 引擎内部维护 |
| 只能用 SQL 属性设置 | `write.format.default` / `write.parquet.row-group-size-bytes` / `write.target-file-size-bytes` / `gc.enabled` | 改用对应的[表属性](table-properties.md) |

### 扩展属性可写的键

下列键不能写入，但可以用 `unset_extra_properties` 删除，方便清理以前误写的键。

| 键 | 应当怎样设置 |
| --- | --- |
| `comment` | 用 `COMMENT ON TABLE`，或建表时的 `COMMENT` 子句 |
| SQL 属性名，例如 `compression_codec`、`max_commit_retry`、`maintenance_enabled` | 写成 SQL 属性，不放进 `extra_properties` |
| `uuid`、`snapshot-count`、`current-snapshot-id`、`current-snapshot-summary`、`current-snapshot-timestamp-ms`、`current-schema`、`default-partition-spec`、`default-sort-order` | Iceberg 保留键，由元数据本身表达 |
| `write.orc.bloom.filter.columns`、`write.orc.bloom.filter.fpp`、`encryption.key-id` | 不支持对应功能 |

下列设置有对应的 SQL 属性，普通表也可以用原始键写入和删除。物化视图只接受 SQL 属性。

| 原始键 | SQL 属性 | 取值 |
| --- | --- | --- |
| `commit.retry.num-retries` | `max_commit_retry` | 0 到 2147483647 的整数 |
| `write.metadata.previous-versions-max` | `max_previous_versions` | 整数。0 仍保留一个旧版本。负数能保存，但实际保留多少取决于目录，不要使用 |
| `write.metadata.delete-after-commit.enabled` | `delete_after_commit_enabled` | 只有 `true` 表示开启，不区分大小写 |
| `write.data.path` | `data_location` | 不检查地址，写入数据时才会发现错误 |
| `write.object-storage.enabled` | `object_store_layout_enabled` | 只有 `true` 表示开启，不区分大小写 |
| `write.parquet.bloom-filter-enabled.column.<列名>` | `parquet_bloom_filter_columns` | 只有 `true` 表示开启。列不存在或类型不支持时忽略 |
| `write.parquet.compression-codec` | `compression_codec` | 只能在 `ALTER TABLE` 中写。可用 `none`、`uncompressed`、`snappy`、`gzip`、`zstd` 或空串，不区分大小写 |

```sql
ALTER TABLE t SET PROPERTIES extra_properties = MAP(
  ARRAY['commit.retry.num-retries', 'write.metadata.previous-versions-max'],
  ARRAY['7', '20']);
```

不能写的键会一次全部列在错误里，取值不合要求也会报错，两种情况都是 `INVALID_TABLE_PROPERTY`。同一项设置不要在一条语句里既用原始键又用 SQL 属性，否则同样报这个错误。建表时显式写 `object_store_layout_enabled = false` 除外，这时以原始键为准。

扩展属性的键和值使用字符串。一次操作中不能重复给出同一个键，设置和删除要分开提交。删除不存在的键默认报错，允许缺失时显式写 `if_exists => true`。禁止修改的键会使整条语句被拒绝。

能保存扩展属性只说明元数据接受了键值。实际效果取决于相应读写路径。比如 `commit.retry.num-retries` 只在允许重新准备的提交中起作用，具体条件见[冲突与重新准备](lake-publication.md#冲突与重新准备)。判断压缩方式时还要检查新写出的文件。保留期限、垃圾回收和文件大小请分别核对[维护过程](maintenance.md)的参数和限制。

## 新旧文件同读

在独占的可写 REST Schema 中确认没有 sales。用有建表、改列、写入、读取和清理权限的账户操作。先保留第一行所在的数据文件，再增加优先级和评分。一个字段演示默认值，另一个演示拓宽。两者分开有实际原因，见本节末尾。

```sql
CREATE TABLE sales (id INTEGER, amount DECIMAL(9,2), detail ROW(qty INTEGER),
    ts TIMESTAMP(6), tz TIMESTAMP(6) WITH TIME ZONE) WITH (format_version=3);
INSERT INTO sales VALUES (1,12.30,CAST(ROW(4) AS ROW(qty INTEGER)),
    TIMESTAMP '2024-02-29 23:15:00.123456',TIMESTAMP '2024-02-29 23:15:00.123456 +08:00');
SHOW CREATE TABLE sales;
ALTER TABLE sales ADD COLUMN priority INTEGER DEFAULT 7;
ALTER TABLE sales ADD COLUMN score INTEGER;
ALTER TABLE sales RENAME COLUMN score TO rating;
ALTER TABLE sales ALTER COLUMN rating SET DATA TYPE BIGINT;
ALTER TABLE sales ALTER COLUMN detail.qty SET DATA TYPE BIGINT;
```

请有元数据读取权限的管理员比较 LoadTable 的 `metadata.schemas`，按 `current-schema-id` 确认当前定义。本次 priority 的字段 ID 为 7，两个默认值均为 7。score 改名为 rating 后 ID 仍为 8，类型从 int 变为 long。detail 内的 qty 保留 ID 6。实际 ID 可不同，按各版定义逐个匹配，不能用列位置识别。

```sql
INSERT INTO sales (id, amount) VALUES (2,6.60);
INSERT INTO sales (id, amount,rating,priority) VALUES (3,0.01,NULL,NULL);
INSERT INTO sales (id, amount,rating,detail) VALUES (4,1.09,3000000000,CAST(ROW(4000000000) AS ROW(qty BIGINT)));
SELECT id, amount, detail.qty, priority, rating FROM sales ORDER BY id;
SELECT typeof(detail.qty), typeof(rating), typeof(amount), CAST(ts AS VARCHAR),CAST(tz AS VARCHAR) FROM sales WHERE id=1;
SELECT snapshot_id FROM "sales$refs";
```

| id | amount | detail.qty | priority | rating | 读回的依据 |
|---|---:|---:|---:|---:|---|
| 1 | 12.30 | 4 | 7 | NULL | 旧文件没有新列，用初始默认值补 priority。嵌套整数按 BIGINT 读取 |
| 2 | 6.60 | NULL | 7 | NULL | 新写入省略 priority，采用写入默认值 |
| 3 | 0.01 | NULL | NULL | NULL | 显式给 NULL，不替换为默认值 |
| 4 | 1.09 | 4000000000 | 7 | 3000000000 | 两处新值都超过 INTEGER 上限 |

前三个类型结果为 bigint、bigint、decimal(9,2)。第一行的不带时区时间保留 23:15:00.123456，+08:00 对应同日 15:15:00.123456 UTC。保存最后一个查询中的 main 快照号。单独执行下列第一条，预期 `NOT_SUPPORTED`。继续只读核对。

```sql
ALTER TABLE sales ALTER COLUMN rating SET DATA TYPE INTEGER;
SHOW CREATE TABLE sales;
SELECT snapshot_id FROM "sales$refs";
SELECT count(*),sum(amount),sum(rating) FROM sales;
```

rating 仍为 BIGINT，快照号不变，合计为 (4,20.00,3000000000)。核对后可执行 `DROP TABLE sales`。后续练习若同样使用 sales，请另开独占 Schema。

**带默认值的列也可拓宽。** 例如 V3 的 `score INTEGER DEFAULT 7` 改名为 rating 并拓宽成 BIGINT，两个默认值都会按原值转成 BIGINT。若外部表的初始值为 7、写入值为 9，旧文件缺列时仍读出 7，新写入省略该列时使用 9。文件中的显式 NULL 保持为空。

## 维护已有的名称映射

Parquet 文件没有字段 ID 时，Iceberg 可以用表属性 `schema.name-mapping.default` 把物理路径关联到字段 ID。已有映射的表改名时，NovaRocks 在同一次提交中保留旧别名并加入新名字。例如把 `a` 改为 `b` 后，旧文件的 a 和新文件的 b 都对应同一个字段。没有映射的表不会因改名自动创建映射。[登记文件](dml.md#登记已有-parquet-文件)时若表缺少映射，则按当时的列名创建。无 ID 的 Parquet 按路径逐段转为小写匹配，所以文件列 `A` 也会命中别名 `a`。

加列或改名可能改变旧文件的含义。假设文件中的 `future` 存着 42，但原映射忽略了它。直接新增同名字段会使旧行意外读到 42。若保留快照中的文件存在这类冲突，操作会失败。可先换用未占用的名字，或在原映射下重写数据并核实历史读者的需求。检查需要读取保留快照的清单和相关 Parquet 页脚，文件不可访问时先恢复访问。

有其他写者时，请分时执行字段变更、安装映射和引用管理。提交时会核对依赖的快照。遇到并发提交冲突，先重新读取表定义和引用再操作。只修改映射属性、增加新分支或把引用移回同一快照，可能绕过 REST 的快照比较。若提交结果未知，请先核对表定义与映射，不要直接重发。
