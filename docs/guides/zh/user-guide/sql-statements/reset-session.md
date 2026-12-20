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

# RESET SESSION

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

撤销连接中的一项覆盖。

## 语法

```text
RESET SESSION [catalog.]property
```

按设置时使用的名称清除覆盖。恢复有效默认值，服务端配置与其他会话不受影响。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
SET SESSION enable_dynamic_filtering = false;
RESET SESSION enable_dynamic_filtering;
SHOW SESSION LIKE 'enable_dynamic_filtering';
```

默认环境中两列都为 true。若应用总在每次请求重发 false，先清理客户端保存的属性。

## 相关操作

[SET SESSION](set-session.md) · [会话属性清单](../configuration/session.md) · [HTTP 客户端](../clients/http.md)
