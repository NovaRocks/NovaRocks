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

# 写入、变更与登记已有文件

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

向已有表追加行用 `INSERT INTO`，将查询结果存入新表用 `CREATE TABLE … AS SELECT`（CTAS）。修改行前先检查[表版本](format-versions.md)和[行级身份](row-lineage.md)。需要一套从建表到清理的示例，可按[三笔交易](changes.md)逐步操作。

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| INSERT INTO（VALUES / SELECT） | ✅ | 零行结果跳过提交 |
| DELETE FROM（元数据删除、V2 位置删除、V3 DV） | ✅ | |
| UPDATE（MOR） | ✅ | V2 主分支和 V3，关联更新用 MERGE |
| MERGE INTO（matched UPDATE / matched DELETE / not matched INSERT） | ✅ | V2 主分支和 V3 |
| `ALTER TABLE … EXECUTE optimize` | ✅ | 见 [maintenance](maintenance.md) |
| CTAS（`CREATE TABLE AS SELECT`） | ✅ | REST 建表与 Native Glue 首次发布支持格式版本 1–3，缺省 2。REST 已有表替换要求 V2 或 V3 |
| TRUNCATE TABLE | ✅ | 清空主分支，含不可见行，保留 schema 和历史 |
| `add_files`（登记已有 Parquet） | ✅ | 按 catalog 启用，规划目标为 v1/v2 非分区表，见下文 |
| CDC sink（Flink-style 持续写入） | ❌ | |

---

## Native Glue 写入

以 [Glue 示例目录](catalog.md#aws-glue) 为例，追加两条记录并把查询结果写入新表。

```sql
INSERT INTO orders_native.scratch.receipts VALUES (7, DECIMAL '8.00'), (8, DECIMAL '9.20');
CREATE TABLE orders_native.scratch.copied AS SELECT * FROM orders_native.scratch.receipts;
ALTER TABLE orders_native.scratch.copied ADD COLUMN detail varchar;
```

CTAS 在首次创建 Glue 条目时就指向完整快照，空结果也有一个追加快照。同名对象已存在时不会替换。已有表的追加、列修改和属性修改采用[条件更新](lake-publication.md#glue-条件更新)。Native Glue 的 UPDATE、DELETE、MERGE、TRUNCATE 与整理操作也走条件更新。V2 使用位置删除文件，V3 使用删除向量。文件登记仍未开放。

## 并发提交政策

每轮提交按操作验证依赖。有 BE 源计算的写入在该计算就绪后进入提交。

| 操作 | 提交时验证 |
|---|---|
| 普通 INSERT（VALUES / SELECT） | 核对同一目标表及写出所用的默认分区规范，可在新 head 上重新准备 |
| `add_files` | 候选路径未在准确 `main` 快照存活。快照变化时复核候选，每轮核对字段解释。REST 提交条件无法比较名称映射属性 |
| 行级 DELETE / UPDATE / MERGE | 按原隔离级别与连续快照窗口核对 |
| 主分支元数据 DELETE | 每轮核对原字段身份，按当前文件证明整文件匹配 |
| 显式分支上无策略、无 WHERE 的整分支 DELETE | 目标 ref 与源读取基线相同 |
| 主分支 TRUNCATE | 核对表与分支身份，清空获胜轮基准中的全部文件 |
| OPTIMIZE | 核对原重写文件、实际输出规范与适用的历史依赖 |
| 绑定基线的文档或分区演进提交 | 目标 ref 与输出基线相同 |
| ANALYZE | 测得统计的快照在准备时存在；发布时存在性不受原子条件保护 |

确定的 Catalog 竞争可按各操作的原预算重读基准并核对依赖。依赖校验失败时以确定未提交的冲突结束。
结果未知时保留派发证据与对象，元数据 DELETE 按原请求核对一次。重试表属性、清理结果与人工核对见 [lake-publication](lake-publication.md)。

## 登记已有 Parquet 文件

在协调节点的目标 Catalog 文件（例如 `catalog/lake.properties`）中设置 `iceberg.add-files-procedure.enabled=true`。缺省关闭。目标在规划时须为 v1/v2，执行时须用非分区 spec，操作追加到 `main`。HMS 保持只读，MV 存储表保留原守卫。调用者需要执行表过程、对目标表执行空列集 SELECT 和 INSERT 的权限。存储身份还要能列举并读取源文件。目录或单文件都可作为 `location`，`format` 须显式给出 `PARQUET`。

```sql
ALTER TABLE lake.sales.orders EXECUTE add_files(
    location => 's3://landing/orders/2026-11-20',
    format => 'PARQUET',
    recursive_directory => 'false'
);
```

| `recursive_directory` | 目录行为 |
| --- | --- |
| `'true'` | 登记可见的子目录文件 |
| `'false'` | 跳过子目录，只登记顶层文件 |
| `'fail'`（缺省） | 遇到可见子目录文件即失败 |

目录中的隐藏条目及目录标记跳过，末尾斜杠不改变这个规则。Trino 484 在路径带末尾斜杠时可能尝试读取顶层 `_SUCCESS`。候选按路径处理，读取时检查实际 Parquet footer。对象存储前缀完全不存在时返回 `NOT_FOUND`。存在的目录或前缀若只有 `_SUCCESS` 等跳过项，仍提交一次空 append。成功返回 `metric_name varchar` 和 `metric_value bigint`，一行 `('added_data_files', N)`。Trino update type 为 `ALTER TABLE EXECUTE`。

### 按文件确定字段

| 单份 Parquet 的字段 ID | 登记行为 |
| --- | --- |
| 全部字段都有 | 按 ID 绑定，文件列顺序和列名可以不同 |
| 全部字段都没有 | 逐段将文件名和映射别名转成小写匹配。父字段、列表元素和 MAP 两侧分别解析 |
| 只有部分字段有 | 返回 `NOT_SUPPORTED`，整批不追加，也不安装映射 |

前两类文件可混在同一个目录。两个物理列不能指向同一个 ID，别名发生歧义时整批失败。未匹配的额外列会被忽略。如果文件或映射为额外列指定了表将来可能分配的 ID，登记会失败，避免以后加列时意外读出旧值。如果文件中出现当前列名，但现有映射缺少该别名，登记返回 `NOT_SUPPORTED`。例如当前列是 `b`，映射只有 `a → 1`，可以登记旧名 `a=7`，登记 `b=8` 前须先核对表定义和映射。

### 第一次登记和改名续写

表缺少 `schema.name-mapping.default` 时，第一次成功登记按提交时的 Schema 安装映射，和追加快照一起生效。首批全部带 ID，或目录只有 `_SUCCESS`、返回 `added_data_files = 0` 时也一样。表已有映射就沿用原文，登记不会把源文件的拼写添加到别名中。

下面假设已有非分区 V2 表 `lake.sales.t(a BIGINT)`，两个路径分别存放一份无 ID 的 Parquet，物理列分别为 `A=7` 和 `b=8`。请换成独占路径。

```sql
ALTER TABLE lake.sales.t EXECUTE add_files(location => 's3://bucket/import/first.parquet', format => 'PARQUET');
SELECT a FROM lake.sales.t WHERE a = 7;
ALTER TABLE lake.sales.t RENAME COLUMN a TO b;
ALTER TABLE lake.sales.t EXECUTE add_files(location => 's3://bucket/import/second.parquet', format => 'PARQUET');
SELECT b FROM lake.sales.t ORDER BY b;
```

第一次查询得到 7，第二次得到 7、8。改名会为字段 1 保留旧别名 `a` 并加入 `b`，之后仍可用独占路径登记旧名文件。首批也可以换成带字段 ID 1 的文件。

**接管存量表前**，核对已有无 ID 文件、旧快照和 TAG。首次安装不会回扫历史文件，可能使原来未命中的值可见。后续[更改现有映射](schema-evolution.md)时会检查保留数据。已有映射中的 `{"names":["unused"]}` 缺省编号表示忽略。NovaRocks 保留这类条目。Trino 484 改列时可能成功更新 Schema 却没有写入新别名，续写前请核对实际属性和新旧列名的读值。

文件带有 ID 时，还会检查表上未出现的字段编号。若表只分配到 #1，文件额外带有 #2，未来新增的列可能误读 #2 中的值。此时整批登记被拒绝，源文件保留。请按目标字段 ID 重新生成文件，去掉冲突字段。曾经分配并已删除的编号不会再分给新列，仍可按原规则忽略。

登记先共享实际读取绑定，能正常忽略未映射的额外列。文件的原始字段只有部分 ID、目标绑定使用当前未支持的载体（如 INT96），都会拒绝。必填列有 NULL 或无法从 footer 确认其 NULL 个数为零时返回 `CONSTRAINT_VIOLATION`。重复的存活路径返回 `ICEBERG_COMMIT_ERROR`。成功后可从 `"orders$files"` 检查登记路径、记录数和列指标，并从 `"orders$snapshots"` 核对追加快照。

准备期间保持输入路径和字节稳定。登记失败时，只清理操作生成且获得删除权的元数据。登记后，文件按表的快照生命周期管理，源在表目录之外也可能在最后一份引用快照过期后被清理。源在表目录内时，应与能扫描同一前缀的外部孤儿文件清理错开。遇到结果未知，按[发布核对流程](lake-publication.md#不确定提交)只读核对原快照标记。结论仍未知时保留对象并禁止自动重试。设计与并发边界见 [ADR-0246](../../../../../adr/ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md).

重新登记旧文件前，先确认没有 FE 或外部写者在回收同一对象。过期提交后回收仍会继续。若 FE A 已读取保护集合，FE B 随后登记旧文件，A 仍可能删除它。换用同一目标的 URI 别名也有这个风险。删除结果未知时使用新的唯一地址。详见[过期后的文件回收](maintenance.md#过期后的文件回收)。

## ✅ INSERT INTO

在已选择的独占 Schema 中运行，确认没有同名表。

```sql
CREATE TABLE orders (id INTEGER, user_id INTEGER, amount DECIMAL(10,2), order_day DATE) WITH (format_version=3);
INSERT INTO orders VALUES (1, 1001, 19.90, DATE '2026-05-01');
INSERT INTO orders (id, user_id, amount) VALUES (2, 1002, 30.00);
INSERT INTO orders SELECT id+10, user_id, amount, order_day FROM orders WHERE id=1;
SELECT id,amount,order_day FROM orders ORDER BY id;
```

三个 INSERT 各返回 1。订单 2 未指定日期，结果为 NULL。订单 11 的金额和日期与订单 1 相同。核对后在本次独占 Schema 中删除 orders。后续小节为独立片段。

输出为零行时跳过提交。v3 的新逻辑行在提交时分配 `first_row_id`，snapshot 的 row range 取实际 manifest-list 分配量，见 [row-lineage](row-lineage.md)。

## 迁移旧覆盖写

`INSERT OVERWRITE` 在解析阶段返回 `SYNTAX_ERROR`。需要按键变更时先验证来源键唯一，再看能否用一条 [MERGE](../../sql-statements/merge-into.md) 表达。`TRUNCATE TABLE` 或 `DELETE` 成功后再 `INSERT INTO` 是两次独立提交。第二句失败时，读者可能只看到已清空的表或缺行的数据。要求原子替换时不要拆成两步。断连时[核对每次发布](lake-publication.md#不确定提交)。

## ✅ DELETE FROM

**执行前核实目标和权限。** 下面三条语句只适合无过滤、无掩码且没有并发写入的测试表。最后一条会清空表。目标有列掩码时 DELETE 被拒绝。只有行过滤时，不论主分支还是指定分支，都必须将过滤条件与用户谓词一起逐行判断，即使省略 WHERE 也一样。见[两种身份看到的结果](../../sql-statements/delete.md#按两种身份核对三笔订单)。

```sql
EXPLAIN DELETE FROM orders WHERE order_day = DATE '2026-11-23';
DELETE FROM orders WHERE order_day = DATE '2026-11-23';
DELETE FROM expired_staging;
```

当 `orders` 以 `order_day` 作 identity 分区时，示例中的日期等值条件可走主分支元数据删除。该路径适用于 Iceberg v1、v2 和 v3。无过滤、无掩码且无 WHERE 的主分支 DELETE 清空获胜轮基准，保留表与快照历史。没有历史快照时提交首个 `delete` 快照。

带 WHERE 时，SQL 和 Connector 共同证明完整谓词由原观察中存活数据的分区 spec 保证。其余条件沿行级 DELETE 准入。行级路径要求 v2 或 v3，v2 写位置删除，v3 在并集部分覆盖时写 Puffin DV，完整覆盖时移除数据文件及其独占的旧删除项。v3 行级删除保持原行 ID。只有行级执行等待 BE。能独立证明恒假或原表无快照的带 WHERE 语句返回 0 并保留快照头。HMS 和 MV 存储表沿原守卫拒绝 DELETE。

元数据 DELETE 从实际发布的 `delete` 快照计算逻辑删除行数。缺少 `deleted-records` 或差值无法表示为非负 BIGINT 时返回 NULL。元数据路径无命中文件时仍产生快照。确定的 Catalog 竞争按原预算重读基准，以原字段条件复核文件，获胜轮可以一并删除匹配的并发追加。可能部分匹配的数据文件报告 `ICEBERG_COMMIT_ERROR`。

`EXPLAIN DELETE` 显示 `TableDelete`、`Values (0 rows)` 或匹配读及行级删除格式。带约束的 `TableDelete` 显示原快照和约束列。显式分支带 WHERE 沿既有行级路径。显式分支无过滤、无掩码且省略 WHERE 时会清空该分支，当前不支持对这一形态做 EXPLAIN。

实现参见 [ADR-0260](../../../../../adr/ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md)。

## ✅ UPDATE 与关联更新（MOR）

```sql
-- 简单 UPDATE
UPDATE orders SET amount = amount * 1.1 WHERE user_id = 1001;

-- 关联其他表更新，按 id 匹配
MERGE INTO orders t
USING (SELECT id, new_amount FROM repricing_staging) s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET amount = s.new_amount;
```

UPDATE 和 MERGE 采用合并读取（MOR）。一次更新只计一行。删除原位置和写入新值在同一次提交中生效，原位置沿用旧文件的分区定义，新值按当前分区定义写出。

- **V2 主分支**写位置删除文件。即使替换了整个文件的所有行，也保留原文件和位置删除记录。仅读取新增数据文件的下游会漏掉删除效果。
- **V3** 按文件合并删除位置。部分覆盖写删除向量，完整覆盖移除数据文件引用及其独占的旧位置删除项。

`novarocks.update.mode`、`write.update.mode` 及其他 `write.*.mode` 不改变算法、可写类型或目标引用限制。

V3 的 MOR 更新行的 `_last_updated_sequence_number` 写 NULL，读时继承实际提交的 data sequence；
其他 branch 先提交也不会使它落到预测的旧版本。入口：`novarocks/query/table-write/src/execution/mutation_flow.rs`。

### 赋值类型与必填约束

先单独查询来源，再对照 `SHOW CREATE TABLE`。可空列允许 NULL，必填列会拒绝实际写入的 NULL。嵌套必填字段只检查可达值，父结构为 NULL 时不会为它检查一个不存在的子值。定长 `fixed(N)` 检查实际的非空字节数，不会补齐或截断。普通 CAST 不能代替写入检查。

## 文本金额会写成什么

在可写的独占 Iceberg Schema 里操作，先确认没有 `sales`、`inventory` 和 `updates`。示例刻意包含错误，请逐条执行。生产金额通常需要定点数，这里用两个浮点列区分特殊值和缺失值。

```sql
WITH src(id,t) AS (VALUES (1,'1.25'), (2,'NaN'), (3,'Infinity'), (4,'bad'), (5,NULL)),
x AS (SELECT id, TRY_CAST(t AS REAL) r, TRY_CAST(t AS DOUBLE) d FROM src)
SELECT id, r,d,is_nan(r),is_infinite(r),r IS NULL,is_nan(d),is_infinite(d),d IS NULL FROM x ORDER BY id;
SELECT CAST('1.25' AS REAL), CAST('NaN' AS REAL), CAST('Infinity' AS REAL), CAST(NULL AS REAL),
       CAST('1.25' AS DOUBLE), CAST('NaN' AS DOUBLE), CAST('Infinity' AS DOUBLE), CAST(NULL AS DOUBLE);
SELECT CAST('bad' AS REAL);
SELECT CAST('bad' AS DOUBLE);
```

前两列浮点结果的 SQL 类型分别为 REAL、DOUBLE。两边判定相同。最后两条 CAST 各自返回 `INVALID_CAST_ARGUMENT`，不用它们生成待写入的行。

| 原文 | CAST | TRY_CAST | is_nan | is_infinite | IS NULL | 写入可空列时采用 TRY_CAST |
|---|---|---|---|---|---|---|
| 1.25 | 1.25 | 1.25 | false | false | false | 1.25 |
| NaN | NaN | NaN | true | false | false | NaN |
| Infinity | Infinity | Infinity | false | true | false | Infinity |
| bad | 失败 | NULL | NULL | NULL | true | NULL |
| SQL NULL | NULL | NULL | NULL | NULL | true | NULL |

保留原值才能分清最后两种来源。业务要求有限金额时还须判断 `is_finite`，仅检查非空会放过两种特殊值。

```sql
CREATE TABLE sales (id INTEGER, r REAL, d DOUBLE) WITH (format_version=3);
INSERT INTO sales SELECT id, TRY_CAST(t AS REAL), TRY_CAST(t AS DOUBLE) FROM (VALUES (1,'1.25'),(2,'NaN'),(3,'Infinity'),(4,'bad'),(5,NULL)) src(id,t);
SELECT id,r,d FROM sales ORDER BY id;
SELECT snapshot_id FROM "sales$refs";
INSERT INTO sales VALUES (6,'NaN','Infinity');
SELECT snapshot_id FROM "sales$refs";
SHOW CREATE TABLE sales;
```

第一句 INSERT 返回 5，读回与上表最后一列逐行相同。第二句在类型分析时返回 `TYPE_MISMATCH`，没有隐式把文本转成浮点数。两次引用头相同，表仍有两个可空浮点列。

### 必填列上的插入、更新和合并

```sql
CREATE TABLE inventory (id INTEGER, r REAL NOT NULL, d DOUBLE NOT NULL) WITH (format_version=3);
INSERT INTO inventory VALUES (1,CAST('NaN' AS REAL), CAST('Infinity' AS DOUBLE));
SELECT snapshot_id FROM "inventory$refs";
INSERT INTO inventory VALUES (2,TRY_CAST('bad' AS REAL), DOUBLE '1.0');
SELECT snapshot_id FROM "inventory$refs";
UPDATE inventory SET r=CAST('Infinity' AS REAL), d=CAST('NaN' AS DOUBLE) WHERE id=1;
SELECT id,r,d FROM inventory;
SELECT snapshot_id FROM "inventory$refs";
UPDATE inventory SET d=TRY_CAST('bad' AS DOUBLE) WHERE id=1;
```

建表时显式声明两个 `NOT NULL`。插入订单 1 成功，计数 1。下一次插入产生 NULL，拒绝后引用头未变。首次 UPDATE 返回 1，读回 (1, Infinity, NaN)。保存此时的新快照，第二次更新因 d 为 NULL 失败。

```sql
CREATE TABLE updates (id INTEGER, v VARCHAR);
INSERT INTO updates VALUES (1,'bad'),(2,'NaN');
MERGE INTO inventory t USING updates s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET d=TRY_CAST(s.v AS DOUBLE)
WHEN NOT MATCHED THEN INSERT (id,r,d) VALUES (s.id,TRY_CAST(s.v AS REAL),TRY_CAST(s.v AS DOUBLE));
SELECT snapshot_id FROM "inventory$refs";
SELECT id,r,d FROM inventory;
SHOW CREATE TABLE inventory;
MERGE INTO inventory t USING updates s ON t.id=s.id
WHEN NOT MATCHED THEN INSERT (id,r,d) VALUES (s.id,TRY_CAST(s.v AS REAL),TRY_CAST(s.v AS DOUBLE));
SELECT id,r,d FROM inventory ORDER BY id;
SELECT count(*) FROM "inventory$snapshots";
```

首次 MERGE 命中订单 1，更新分支得到 NULL，整句失败。以上三次必填约束失败在 HTTP 错误中均可见 `GENERIC_USER_ERROR` 和 `query.execution.invalid_data`。快照仍是成功更新后的那一个，定义中仍有两处 `NOT NULL`，也没有订单 2。只保留插入分支后返回 1，读回 (1, Infinity, NaN)、(2, NaN, NaN)，共三个快照。来源中仍有 bad，若在来源查询里先做普通 CAST，转换可能在选择 WHEN 之前就失败。

确认操作结论且没有其他使用者后，分别执行 `DROP TABLE updates`、`DROP TABLE inventory` 和 `DROP TABLE sales`。断线时先走[提交核对](lake-publication.md#不确定提交)。

## ✅ MERGE INTO

目标可以是 V2 主分支或 V3 表。来源可以是表、查询或内联 VALUES。关联更新使用 MERGE，UPDATE 不接受 FROM。

```sql
MERGE INTO orders t
USING (SELECT id, user_id, amount, ts FROM orders_changes) s
   ON t.id = s.id
 WHEN MATCHED THEN UPDATE SET amount = s.amount, ts = s.ts
 WHEN NOT MATCHED THEN INSERT (id, user_id, amount, ts) VALUES (s.id, s.user_id, s.amount, s.ts);
```

同一条语句可以按顺序写多条 MATCHED 和 NOT MATCHED。对每一对匹配记录，只有第一条条件成立的 MATCHED 生效。没有匹配目标的来源行按顺序选择一条 INSERT。见[同一订单上的多次操作](order-updates.md#同一订单上的多次操作)。

匹配源的多行命中同一目标行可能导致语句失败。先按连接键分组，用 `HAVING count(*) > 1` 排查重复。不要依赖源行顺序来决定保留哪次更新。

### MERGE 写入分支

V3 可以在目标表名后写 `@dev`。可按[三笔交易的变更练习](changes.md)创建标签、试写分支，再分别查询 main 和 dev。`write.row-lineage` 不能为 V2 打开这项能力。

## ✅ CTAS（CREATE TABLE AS SELECT）

```sql
CREATE TABLE t_new AS SELECT * FROM t_old;
```

REST CTAS 与普通 `CREATE TABLE` 共用位置规则。优先使用显式或继承的 `location`，其次在 namespace 的位置下生成 `<表名>-<UUID>`。读取 namespace 失败会中断建表。HMS 在产生副作用前拒绝 CTAS。

| 请求 | 位置及提交方式 |
|---|---|
| 新建，位置已确定 | 请求暂存创建，按返回的实际表位置检查是否已有文件。普通目录非空时返回 `ICEBERG_FILESYSTEM_ERROR`。表桶根按其存储规则处理。用 `assert-create` 一次发布初始化、数据和适用的写时统计 |
| 普通新建，namespace 未指定位置 | Catalog 立即创建并返回位置及 UUID，然后向该表追加。装载失败时表可能已存在 |
| `OR REPLACE`，目标不存在 | 即使位置未定也请求暂存创建。服务拒绝时停止，不自动改用立即创建 |
| `OR REPLACE`，目标已存在 | 保留原位置和 UUID，提交新定义和新根。指定不同位置时报 `INVALID_TABLE_PROPERTY` |

格式版本缺省 2，可通过 `format_version` 选择 1、2 或 3。显式 `write.row-lineage` 作为普通表属性保留，
v3 的 lineage 能力由格式版本决定。REST 替换要求原表为 V2 或 V3，且不能降级。
替换 V3 表时，请指定 `WITH (format_version = 3)` 或从来源继承该版本。缺省的 2 会导致降级失败。
Native Glue 只支持首次创建，不支持 `OR REPLACE`。

REST 普通定义建表、`WITH NO DATA` 和零行查询结果都发布空追加快照并跳过写时统计。
普通定义建表按 DDL 完成。CTAS 返回写入行数，`IF NOT EXISTS` 在分析阶段发现表已存在时返回 0 行。
CTAS 分析后被并发建表抢先时，返回 `TABLE_ALREADY_EXISTS`。确定拒绝时清理本语句拥有的对象，结果未知时按
[lake publication](lake-publication.md#不确定提交) 核对。

## 大表定义与内部请求大小

即使只插入一行，字段说明、列类型和分区信息也可能占用大量传输空间。读写请求携带的表定义不同，
写入成功的表在读取时仍可能超过内部请求限制。遇到此类错误时，请核对投影列和完整任务请求的大小。
如需调整 `novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes`，
请同时核对 Coordinator 和各 Worker 的配置与可用内存。

## ✅ TRUNCATE TABLE

**有 DELETE 权限即可清空全部行，行过滤和列掩码不能保护不可见数据。** 仅在确认目标、停止其他写入且确实要清空主分支时执行。语句不接受 `@dev`，如只要变更指定分支，请先[核对分支与权限](../../sql-statements/delete.md#清空一个分支并核对主分支)。

发布主分支的清空 snapshot，将所有 data / delete / DV 逻辑条目标为 DELETED，保留 schema 和历史
snapshot。它不启动 BE 数据 writer，也不立即删除历史仍引用的物理文件。

```sql
TRUNCATE TABLE orders;
```

支持 v2 与 v3；`TRUNCATE ... PARTITION (...)` 和 `TRUNCATE ... WHERE ...` 在解析阶段拒绝。

## 接入持续变更

NovaRocks 没有持续消费变更流的 SQL 命令。按批次处理时，先[确认原始事件窗口可读](table-changes.md)并核对[更新和重放条件](order-updates.md)。把变更写入来源表后，核对主键、变更顺序及重复数据，再选择 MERGE 或独立写入。其他引擎持续写入 Iceberg 时，先确认表版本、删除文件和字段类型均能读取。排查延迟时对照源端提交的快照 ID 和当前表的[引用清单](metadata-tables.md)。
