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

# SET SESSION

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

覆盖后续语句使用的属性。

## 语法

```text
SET SESSION [catalog.]property = expression
```

按属性定义核对类型、范围及可写性。Catalog 属性用目录名限定。SQL 成功后客户端保存变更，其他独立连接保留各自设置。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
SET SESSION enable_dynamic_filtering = false;
SHOW SESSION LIKE 'enable_dynamic_filtering';
```

Value 变为 false，Default 未变。结束对照时用 [RESET SESSION](reset-session.md) 清除。

## 相关操作

[会话属性清单](../configuration/session.md) · [HTTP 客户端](../clients/http.md)
