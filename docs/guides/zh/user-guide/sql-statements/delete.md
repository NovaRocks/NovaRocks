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

目标有行过滤时，即使省略 WHERE，也只删除可见行。这个规则也适用于分支。目标有列掩码时拒绝删除。**不要用 TRUNCATE 绕过拒绝，它会删除不可见的行。** 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
DELETE FROM table_name [ @branch ] [ WHERE condition ]
```

普通比较不会选中 NULL，删除缺失值用 IS NULL。主分支和指定分支都支持 LIKE、IN、NOT IN 和可规划的相关 EXISTS。只有条件为 TRUE 才删除。先对相同目标做 SELECT，再用支持的 EXPLAIN 形式查看路径。预览和写入之间其他提交仍可能改变结果。

- 主分支能确认目标文件中的整批行都命中时，可通过元数据移除文件引用。不能仅由谓词看似匹配分区就判定执行方式。
- 需要逐行处理时，V1 不支持，V2 使用位置删除，V3 可使用删除向量。原始文件可能仍被历史快照引用。保留策略和物理清理见[维护](../connectors/iceberg/maintenance.md)。

## 用子查询筛选

假设 orders 只有订单 7、8、9，blocked 只有 8、8 和 NULL。下列三种写法分别从这个初态开始。先用相同的 WHERE 查询订单号，再决定是否执行删除。

```sql
DELETE FROM orders WHERE id NOT IN (SELECT id FROM blocked);
DELETE FROM orders WHERE id IN (SELECT id FROM blocked);
DELETE FROM orders WHERE EXISTS (SELECT 1 FROM blocked b WHERE b.id=orders.id);
```

第一句删 0 行。8 在列表中，7 和 9 与 NULL 比较的结果为未知。后两句各删 1 行，都只删除订单 8。EXISTS 只判断子查询是否返回过行。即使 blocked 里有两条 8，也不会重复计数。

## 示例

本组示例按 [INSERT](insert-into.md) → [UPDATE](update.md) → [MERGE](merge-into.md) → [DELETE](delete.md) → [TRUNCATE](truncate-table.md) 串行执行。使用独占 REST Schema，将 demo_shop 换成你的名称。先确认 MERGE 后有四行。

```sql
SELECT id,amount FROM lake.demo_shop.sales WHERE id=3;
DELETE FROM lake.demo_shop.sales WHERE id=3;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
```

预览只有 (3,300)。删除计数为 1，保留 (1,150)、(2,250)、(4,400)。如果客户端没有拿到最终结果，先检查这些键和提交记录，尤其要留意同一键是否被其他写入重新创建。

## 相关操作

[TRUNCATE TABLE](truncate-table.md) · [历史查询](../connectors/iceberg/time-travel.md)

## 按两种身份核对三笔订单

只在隔离的 REST Catalog 中演练。管理员能查看全部行并管理表，Alice 为受限用户。先核对双方的[文件授权](../security/access.md#行过滤与列掩码)、Catalog 和表名，停止其他写入。下表**每行均从独立的三行副本开始**，替换 SQL 和策略中的 `demo_policy` 为各自全新的 Schema 名。无法确认策略已生效时不要执行删除。

管理员分别建表，设置 V3 以便同时验证分支写入。

```sql
CREATE SCHEMA lake.demo_policy;
CREATE TABLE lake.demo_policy.orders
  (id BIGINT NOT NULL, region VARCHAR, amount BIGINT, phone VARCHAR)
  WITH (format_version = 3, partitioning = ARRAY['region']);
INSERT INTO lake.demo_policy.orders VALUES
  (1, 'east', 10, '1234'), (2, 'west', 20, '5678'), (3, NULL, 30, '9999');
SELECT id FROM lake.demo_policy.orders ORDER BY id;
```

管理员应看到 1、2、3。给 Alice 对这张实验表的 SELECT 和 DELETE 权，设置 `"filter": "region = 'east'"`。需要掩码的副本再加 `"columns": [{"name": "phone", "mask": "'****'"}]`。在 Alice 连接执行 `SELECT id, phone FROM lake.demo_policy.orders`，应只看到 1，电话在有掩码时为四个星号。每次变更规则先用新请求确认生效。

| Alice 的权限与策略 | Alice 执行的独立操作 | 管理员执行上面的有序查询核对 |
|---|---|---|
| 只有行过滤 | `DELETE FROM lake.demo_policy.orders` | 删除计数 1，剩 2、3。Alice 再查为空，不能据此认定表空了 |
| 行过滤和电话掩码 | `DELETE FROM lake.demo_policy.orders` | 报 `NOT_SUPPORTED`，仍有 1、2、3，快照未推进 |
| 同样的过滤与掩码，**此副本允许清空** | `TRUNCATE TABLE lake.demo_policy.orders` | 剩零行。只授 DELETE 权也足以清空 |
| 去掉 DELETE 权，保留 SELECT | `DELETE FROM lake.demo_policy.orders` | 权限不足，仍有 1、2、3 |

再取一份新副本。**系统级文件授权不支持管理分支**，即使管理员有表所有权，创建分支也会返回 `NOT_SUPPORTED`。由有权管理分支的管理员在隔离环境先执行 `CREATE BRANCH dev IN TABLE lake.demo_policy.orders`，确认主分支和 dev 起点相同。再从启用文件授权的测试服务接入同一表，仅给 Alice 东区行过滤和实验表 SELECT、DELETE 权。验证可见行后，Alice 执行 `DELETE FROM lake.demo_policy.orders @dev`，删除 1 行。管理员分别查两条引用。

```sql
SELECT id FROM lake.demo_policy.orders FOR VERSION AS OF 'dev' ORDER BY id;
SELECT id FROM lake.demo_policy.orders ORDER BY id;
```

dev 剩 2、3，主分支仍有 1、2、3。若请求结果未知，保留两条引用及[快照与请求记录](../connectors/iceberg/lake-publication.md#不确定提交)，停止重试和清理。核实后撤回演练授权，由管理员从原建分支的入口执行 `DROP BRANCH dev IN TABLE lake.demo_policy.orders`，再逐份删除实验表和空 Schema。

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
