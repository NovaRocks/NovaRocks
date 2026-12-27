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

# USE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

改变未限定名称的查找位置。

## 语法

```text
USE [ catalog. ]schema
```

指定两段名同时选 Catalog 和 Schema，单段名依赖当前 Catalog。成功后后续请求要带回选择结果。原有全限定名仍指向原对象。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
USE system.runtime;
SELECT current_catalog, current_schema;
SHOW TABLES LIKE 'n%';
```

依次看到 system、runtime 和包含 nodes 的清单。本次默认位置是只读系统目录，写表前切回业务 Schema。

## 相关操作

[会话属性清单](../configuration/session.md) · [HTTP 客户端](../clients/http.md)
