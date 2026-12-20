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

# CREATE SCHEMA

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

在指定 Catalog 中新建一个命名空间，供表和视图使用。

## 语法

```text
CREATE SCHEMA [ IF NOT EXISTS ] [catalog.]schema [ WITH (property = value [, ...]) ]
```

省略 Catalog 时使用连接的当前 Catalog。用户必须能在目标服务建命名空间。位置等属性取决于 Connector 和仓库策略，不能把其他引擎的属性直接照搬。IF NOT EXISTS 只处理同名对象已存在的情况，不验证其位置、所有者或为空。

## 示例

使用可写的 Iceberg REST Catalog。先把 `demo_shop` 换为你新选的独占名称。不要复用业务命名空间。

```sql
CREATE SCHEMA lake.demo_shop;
SHOW SCHEMAS FROM lake LIKE 'demo!_shop' ESCAPE '!';
SHOW TABLES FROM lake.demo_shop;
```

名称应精确匹配，表列表为空。LIKE 中的下划线可匹配单个字符，例子显式转义。若建 Schema 已报重名，停止后续操作并更换名称。其余示例中的 demo_shop 要统一替换。

## 相关操作

[CREATE TABLE](create-table.md) · [DROP SCHEMA](drop-schema.md)
