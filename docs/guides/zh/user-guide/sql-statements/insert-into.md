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

# INSERT INTO

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

向已有表追加行。需要用查询建立新表时，参见 [CREATE TABLE AS](create-table-as.md)。

补齐默认值和转换类型后，每行都必须通过目标的行过滤。任何一行得到 FALSE 或 NULL 时整句报 `PERMISSION_DENIED`。目标有列掩码，或过滤需要尚未生成的目标隐藏值时，返回 `NOT_SUPPORTED`。INSERT SELECT 的来源按读取策略处理。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
INSERT INTO table_name [ @branch ] [ (column [, ...]) ] query
```

目标列清单决定对应顺序。省略清单时先核对当前列顺序。[分支演练](delete.md#清空一个分支并核对主分支)对照了省略列与显式 NULL。指定清单时，源查询的第一列写入清单第一列，即使源列别名不同。缺列、显式 NULL 和列的读写默认值分别处理，先查[列默认值](../connectors/iceberg/default-values.md)与 NOT NULL 约束。

来源可以是 [VALUES](values.md)、SELECT 或 [TABLE](table.md)。需要显式转换时先运行 SELECT 核对坏值和目标精度。历史读取使用版本限定。写分支先查引用类型，注意[标签保护与并发限制](../connectors/iceberg/branches-and-tags.md#标签保护与并发限制)。

## 示例

本组示例按 [INSERT](insert-into.md) → [UPDATE](update.md) → [MERGE](merge-into.md) → [DELETE](delete.md) → [TRUNCATE](truncate-table.md) 串行执行。使用独占 REST Schema，将 demo_shop 换成你的名称。 先确认 sales 和 updates 两个名称尚未使用。

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER) WITH (format_version=3);
INSERT INTO lake.demo_shop.sales (amount,id) VALUES (100,1),(200,2),(300,3);
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
INSERT INTO lake.demo_shop.sales SELECT id+10,amount FROM lake.demo_shop.sales WHERE amount<0;
SELECT count(*) FROM lake.demo_shop."sales$snapshots";
```

第一条 INSERT 写 3 行。按 id 查看得到 (1,100)、(2,200)、(3,300)。第二条 INSERT 没找到负金额，返回 0，不提交新快照。在这张刚建且没有其他写入的表上只有一个快照。

连接断开后先查可唯一识别的业务键、批次和快照。再次提交相同的 INSERT 可能追加重复行。

## 相关操作

[UPDATE](update.md) · [发布结果未知时](../connectors/iceberg/lake-publication.md#不确定提交)

参见[文本金额写入实测](../connectors/iceberg/dml.md#文本金额会写成什么)，对照 NaN、无穷值、无法解析的文本与必填列拒绝时的快照。
