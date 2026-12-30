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

## 恢复连接身份

```sql
RESET SESSION AUTHORIZATION;
SELECT current_user, current_groups();
```

这条命令清除客户端保存的[授权用户](set-session.md#切换后续语句的用户)。即使未曾切换也可执行。仍须有合法请求身份和 `SESSION_AUTHORIZATION` 能力。收到成功终页的 `X-Trino-Reset-Authorization-User: true` 后，客户端恢复配置的会话用户、连接用户或当前登录映射。JDBC 清除原始角色，CLI 可以继续发送 `NONE`。失败时保留原状态。

归还池化连接前先等 RESET 成功，再核对身份。若连接中断而无法确认，丢弃这条连接。RESET 不撤销已提交的查询，也不清除连接中的其他属性或外部目录凭据。

## 相关操作

[SET SESSION](set-session.md) · [会话属性清单](../configuration/session.md) · [HTTP 客户端](../clients/http.md)
