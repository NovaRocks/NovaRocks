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

# SHOW CREATE SCHEMA

[语句索引](README.md) · [查找对象与管理会话](metadata.md)

取得指定库的建库语句。省略目录名时使用当前目录。

## 语法

```text
SHOW CREATE SCHEMA [catalog.]schema
```

结果只有一行，列名为 `Create Schema`，类型为 `varchar`。语句中使用完整库名。目录提供位置或所有者时，输出可能包括 `location` 或 `AUTHORIZATION`。分享前检查其中的位置和身份信息。

## 示例

在已存在的 Hive 库上执行，按部署替换目录名和库名。

```sql
SHOW CREATE SCHEMA warehouse.sales;
```

若库的位置为 `s3://warehouse/sales`，输出包含 `CREATE SCHEMA warehouse.sales` 和 `location = 's3://warehouse/sales'`。查看定义不会创建库。Hive 的表转发不改变这里查询的目录。

库不存在时返回 `SCHEMA_NOT_FOUND`。使用文件访问控制时，需在相应层拥有库。即使拥有库内某张表，也不会因此获得查看库定义的权限。

## 相关操作

[SHOW SCHEMAS](show-schemas.md) · [SHOW CREATE TABLE](show-create-table.md)
