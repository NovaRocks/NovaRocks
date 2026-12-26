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

# DELETE

[对照两种 DELETE 计划、更新计数和快照](mutation-checks.md)

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

移除满足谓词的行。删除前检查分支、谓词和预期行数，没有行过滤时省略 WHERE 会影响整个目标。

目标有行过滤时，即使省略 WHERE，也只删除可见行。这个规则也适用于分支。目标有列掩码时拒绝删除。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
DELETE FROM table_name [ @branch ] [ WHERE condition ]
```

普通比较不会选中 NULL，删除缺失值用 IS NULL。当前 DELETE 谓词不支持子查询。先对相同目标做 SELECT，再用支持的 EXPLAIN 形式查看路径。预览和写入之间其他提交仍可能改变结果。

- 主分支能确认目标文件中的整批行都命中时，可通过元数据移除文件引用。不能仅由谓词看似匹配分区就判定执行方式。
- 需要逐行处理时，V1 不支持，V2 使用位置删除，V3 可使用删除向量。原始文件可能仍被历史快照引用。保留策略和物理清理见[维护](../connectors/iceberg/maintenance.md)。

## 示例

本组示例按 [INSERT](insert-into.md) → [UPDATE](update.md) → [MERGE](merge-into.md) → [DELETE](delete.md) → [TRUNCATE](truncate-table.md) 串行执行。使用独占 REST Schema，将 demo_shop 换成你的名称。 先确认 MERGE 后有四行。

```sql
SELECT id,amount FROM lake.demo_shop.sales WHERE id=3;
DELETE FROM lake.demo_shop.sales WHERE id=3;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
```

预览只有 (3,300)。删除计数为 1，保留 (1,150)、(2,250)、(4,400)。如果客户端没有拿到最终结果，先检查这些键和提交记录，尤其要留意同一键是否被其他写入重新创建。

## 相关操作

[TRUNCATE TABLE](truncate-table.md) · [历史查询](../connectors/iceberg/time-travel.md)

## 清空一个分支并核对主分支

以下示例假定执行用户没有行过滤和列掩码。

本例和前面的五步演练独立。使用另一个全新 Schema。在 V3 表中分别写入省略列和显式 NULL，再从该快照分出 dev。后续写入指定的是分支名，读取使用 FOR VERSION AS OF 指明同一引用。

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER DEFAULT 9)
WITH (format_version=3);
INSERT INTO lake.demo_shop.sales (id) VALUES (1);
INSERT INTO lake.demo_shop.sales VALUES (2, NULL);
SELECT * FROM lake.demo_shop.sales ORDER BY id;
CREATE BRANCH dev IN TABLE lake.demo_shop.sales;
INSERT INTO lake.demo_shop.sales @dev VALUES (3,2);
UPDATE lake.demo_shop.sales @dev SET amount=15 WHERE id=1;
SELECT * FROM lake.demo_shop.sales FOR VERSION AS OF 'dev' ORDER BY id;
DELETE FROM lake.demo_shop.sales @dev WHERE id=2;
DELETE FROM lake.demo_shop.sales @dev;
SELECT * FROM lake.demo_shop.sales FOR VERSION AS OF 'dev' ORDER BY id;
SELECT * FROM lake.demo_shop.sales ORDER BY id;
```

| 检查点 | 可见数据或结果 |
|---|---|
| 创建分支前 | (1,9)、(2,NULL)。只有省略的列用了默认值 |
| dev 上追加并更新后 | (1,15)、(2,NULL)、(3,2) |
| 删除 dev 的订单 2 | 影响 1 行 |
| 不带 WHERE 删除 dev | 剩余两行都消失。此路径返回的计数为空，不能解释为删除了零行 |
| 最后读主分支 | 仍是 (1,9)、(2,NULL) |

单独查询 `count(*)` 才能核对分支当前的行数。不要把 `DELETE FROM t @dev` 简写成 `DELETE FROM t`，后者会改变主分支。演练完先 [DROP BRANCH](drop-branch.md)，再删除实验表与专用 Schema。
