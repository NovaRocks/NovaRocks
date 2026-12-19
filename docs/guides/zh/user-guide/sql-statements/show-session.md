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

# SHOW SESSION

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

对照当前值和默认值。

## 语法

```text
SHOW SESSION [ LIKE 'pattern' [ ESCAPE 'escape' ] ]
```

`Name` 是属性名，`Value` 为当前值，`Default` 为默认值，`Type`、`Description` 说明类型与用途。LIKE 按名称过滤，`_` 占一个字符。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
SHOW SESSION LIKE 'enable_dynamic_filtering';
```

在默认部署中，布尔属性的 Value、Default 都为 true。客户端传入初始值时两列可能不同。

## 相关操作

[会话属性清单](../configuration/session.md) · [HTTP 客户端](../clients/http.md)
