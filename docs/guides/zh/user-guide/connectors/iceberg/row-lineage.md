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

# Row Lineage（V3 行级身份）

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

要核实整理文件后订单有没有变，只看文件路径或行号会误判。V3 的 `_row_id` 标识逻辑行，`_last_updated_sequence_number` 记录最近一次逻辑变更的序号。先固定表和引用，按业务键核对值，再看这两列。相同的行可以出现在多个快照里，唯一性要在**同一个快照内**检查。

## 启用方式

row lineage 只由格式版本决定：所有 v3 表都提供这两列，不读取 `write.row-lineage`。
无属性或属性为 `false` 的 v3 表同样支持；带属性为 `true` 的 v2 表仍不具备 v3 能力。
建表例子：

```sql
CREATE TABLE orders (id BIGINT, v INT) WITH (format_version = 3);
```

v3 表中：
- INSERT INTO 追加的新逻辑行在实际提交时分配 `_row_id`
- UPDATE 复用原行的 `_row_id`，仅推进 `_last_updated_sequence_number`
- DELETE 不分配新 ID；部分覆盖写 DV，完整覆盖逻辑移除数据文件及独占旧位置删除项
- 写指定分支要求 V3。V2 主分支也可以执行 MERGE

## ✅ 元数据列读

使用 Trino SQL 时显式引用 `"$row_id"` 和 `"$last_updated_sequence_number"`。两列均为 BIGINT，分别读取下文的 `_row_id` 和 `_last_updated_sequence_number`。普通 `SELECT *` 不包含隐藏列。

```sql
SELECT id, v, "$row_id", "$last_updated_sequence_number"
  FROM orders
 ORDER BY "$row_id";
```

`_row_id` 表达逻辑行身份；行内 NULL 从文件 first-row-id 和位置继承。物理存储的 `_row_id` 优先于
位置推导，所以保留源 ID 的重写文件不要求行顺序仍与 first-row-id 连续。
`_last_updated_sequence_number` 优先使用行内非空值，否则继承数据文件的数据序列号。

假设两个文件在 V2 分两次追加，数据序列号分别为 1 和 2。只将表格式升至 V3 时，旧行没有分配 ID，`_row_id` 为 NULL，更新序列号仍分别是 1 和 2。如果下一次提交更新第一个文件中的一行，该行取得新 ID 和本次提交的数据序列号。第二个文件中的未改行仍显示 2。部分其他读取器可能在分配 ID 之前将两列都显示为 NULL，核对时以原快照的清单为准。

首次 v3 提交为保留的历史 manifest 分配范围。UPDATE 与所有 MERGE 形状统一使用 MOR，
无需设置 write-mode 属性；旧行的匹配与删除仍使用 Connector 签发的物理身份。
MERGE 按 `_file` 判断匹配，并按物理位置和选中的 WHEN 判重，不以可能为空的 `_row_id` 判断是否命中。
[物化视图](materialized-views.md)可完整读取 v2 和 v3 基表。依赖行谱系的增量算法还需核对具体快照的 row range。

## INSERT 的行标识分配

新逻辑行的 `_row_id` 和 entry/manifest first_row_id 留空，由 manifest-list writer 按本轮表级
next-row-id 分配。没有物理行 ID 时，读端从继承的 first_row_id 与文件内位置推导。

- 已赋值的 EXISTING/DELETED 条目显式保留继承来的 first_row_id，data/file sequence 保留源值。
- v2 升级到 v3 后尚未赋值的历史 EXISTING 文件继续留空，在第一次提交中获得 ID，计入实际分配量。
- snapshot first-row-id 来自本轮 next-row-id，added-rows 来自 manifest-list 的实际分配结果；
  row range 属于 snapshot，不是每个 data file 的预测预算。
- 同一目标行只有一份更新结果时，这份结果继承已有 ID。若不同 WHEN 为该行生成两份更新结果，两份都取得新 ID。新增行也各自取新 ID。

## ✅ DELETE 与 DV 合并

v3 DELETE 将本次与旧删除位置按文件合并；部分覆盖写最终 DV，完整覆盖逻辑移除数据文件及它独占的旧位置删除项（含旧 DV），不新增 DV。DELETE 不写新 data file，保留行的 `_row_id` 不变；scan 应用当前 snapshot 的文件和删除效果。
它不产生新的逻辑行 ID；若本次提交同时携带尚未赋值的历史文件，这些历史行仍需完成首次 ID 分配。

## ✅ MOR UPDATE

UPDATE 与 MERGE 的更新分支统一使用 MOR，write-mode 属性不影响策略：

- 旧物理行按同一逐文件规则删除：部分覆盖写 DV；完整覆盖移除 data file 及它独占的旧位置删除项，不新增 DV。这不是 COW 整文件重写
- 单次更新沿用已有 `_row_id`。多个更新结果或没有可继承 ID 时按新行分配
- 改后行的 `_last_updated_sequence_number` 写 NULL，由新文件 data sequence 继承实际提交版本

例如 main 上开始 UPDATE 时表级 sequence 为 10，另一个 branch 先提交用掉 11，而 main head 未变。
UPDATE 实际提交为 12，更新行读出的版本也是 12。写入前预测 11 会出错，即使“目标 ref 未变”检查通过。
MERGE 的新插入行同样按实际提交继承版本。源中未改变行和重写旧数据则保留已解析的实际逻辑年龄。

## 整理前后如何核对

在独占的可写 REST Schema 里从空白开始，跳过上文单独的建表示例。需要写入、更新和执行维护过程的权限。运行时保存每次查询的两列元数据，实际编号可能不同。

```sql
CREATE TABLE orders (id BIGINT, v INTEGER) WITH (format_version=3);
INSERT INTO orders VALUES (1,10),(2,20);
INSERT INTO orders VALUES (3,30);
SELECT id,v,_row_id,_last_updated_sequence_number FROM orders ORDER BY id;
UPDATE orders SET v=21 WHERE id=2;
SELECT id,v,_row_id,_last_updated_sequence_number FROM orders ORDER BY id;
ALTER TABLE orders EXECUTE optimize;
SELECT id,v,_row_id,_last_updated_sequence_number FROM orders ORDER BY id;
SELECT count(*),count(DISTINCT _row_id) FROM orders;
```

| 时点 | 订单 2 的 v | 行 ID | 最近更新序号 |
|---|---:|---:|---:|
| 追加后 | 20 | 1 | 1 |
| 更新后 | 21 | 1 | 3 |
| 整理后 | 21 | 1 | 3 |

这次执行重写了三个数据文件，移除一个删除文件，新增一个数据文件。最后一次计数得到 (3,3)，三笔订单的值、ID 和更新序号都与整理前一致。只比较两个计数还不足以证明每笔订单保留身份。若过程没有选择文件，这一轮也无法证明发生了重写。

确认提交结论后执行 `DROP TABLE orders`。若出现断连，先[查实际发布](lake-publication.md#不确定提交)。跨分支可继续看[分支变更与回查](changes.md)。跨引擎时另核写入方是否保留行身份。
