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

# ALTER VIEW

[语句索引](README.md) · [CREATE VIEW](create-view.md) · [普通视图的受托权限](../security/access.md#普通视图的受托权限)

将普通 DEFINER 视图的所有者改为另一个用户，保留查询、输出列和注释。支持可写的 Iceberg REST 视图和本地视图。本地视图只保留到当前 FE 进程退出。

## 语法

```text
ALTER VIEW view_name SET AUTHORIZATION [ USER ] user_name
```

文件规则要求执行者对目标视图有 `OWNERSHIP`，且 `authorization` 允许转给目标用户。用户名保留大小写。系统不查验用户名是否存在，也不会给新所有者授予源对象权限。转给当前所有者时仍检查权限，通过后不再提交变更。

## 示例

在可写 Iceberg REST Catalog 的独占 Schema 中运行，将 `lake.demo_shop` 替换成本次专用名称。使用未占用的视图名。执行者须有创建、替换、查看定义、转给 `NewOwner`、读取和删除视图的权限。

```sql
USE lake.demo_shop;
CREATE VIEW lake.demo_shop.security_contract COMMENT 'saved' AS SELECT 1 AS marker;
CREATE OR REPLACE VIEW lake.demo_shop.security_contract COMMENT 'saved'
SECURITY DEFINER AS SELECT 3 AS marker;
SHOW CREATE VIEW security_contract;
ALTER VIEW security_contract SET AUTHORIZATION USER NewOwner;
SHOW CREATE VIEW security_contract;
SELECT marker FROM lake.demo_shop.security_contract;
DROP VIEW IF EXISTS lake.demo_shop.security_contract;
```

两次 [SHOW CREATE VIEW](show-create-view.md) 都显示 `COMMENT 'saved' SECURITY DEFINER AS` 和 `SELECT 3 AS marker`，不显示 `NewOwner`。查询返回 3。本例没有基表。转让生产视图前请核对新所有者的受托权限，串行执行替换和转让，随后核对模式、Catalog 中的所有者和实际读者的查询结果。

## 常见错误

| 错误码 | 检查项 |
|---|---|
| `TABLE_NOT_FOUND` | 名称不存在，或指向基表、物化视图等其他对象 |
| `NOT_SUPPORTED` | 目标是 `ROLE`，或已获转让权限但视图为 INVOKER。后者没有所有者，需改用 `CREATE OR REPLACE VIEW … SECURITY DEFINER` 切换模式 |
| `INVALID_ARGUMENTS` | 目标用户名全为空白 |
| `PERMISSION_DENIED` | 核对执行者的目标权限和转让规则。若转让成功后读者查询被拒，再核对新所有者的组和源对象权限 |

普通视图不支持 `ALTER VIEW … RENAME TO`。
