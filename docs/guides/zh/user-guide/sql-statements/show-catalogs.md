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

# SHOW CATALOGS

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

查看当前能发现的目录。

## 语法

```text
SHOW CATALOGS [ LIKE 'pattern' [ ESCAPE 'escape' ] ]
```

返回一列 `Catalog`。LIKE 过滤名称，`%` 匹配任意长度，`_` 匹配单字符。要查字面的下划线，可用 `LIKE 'a!_b' ESCAPE '!'`。目录名可见时仍需验证 BE 配置、存储权限和实际读表。

## 示例

直接在已连接的 FE 执行。

```sql
SHOW CATALOGS LIKE 'sys%';
```

能看到 `system`。查看某目录下的命名空间用 [SHOW SCHEMAS](show-schemas.md)。

## 相关操作

[系统表和字段](system-tables.md) · [查找对象与管理会话](metadata.md)
