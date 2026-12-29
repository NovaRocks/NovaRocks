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

## 切换后续语句的用户

在已允许代理的连接中，Trino 484 CLI 和 JDBC 可以保存授权用户。例如连接的会话用户为 `alice`，且策略允许她代理 `reporter`。

```sql
SELECT current_user, current_groups();
SET SESSION AUTHORIZATION 'reporter';
SELECT current_user, current_groups();
RESET SESSION AUTHORIZATION;
SELECT current_user, current_groups();
```

核对三次用户依次为 `alice`、`reporter` 和 `alice`。等每条命令成功后再提交依赖它的语句。SET 仍归 Alice，RESET 归 reporter。原查询的结果链接和权限保持不变。

目标可以是单个标识符或字符串，保留大小写。`DEFAULT` 是用户名。要清除覆盖，执行 [RESET SESSION AUTHORIZATION](reset-session.md#恢复连接身份)。带等号的 `SET SESSION authorization = 'x'` 仍按属性处理。

服务端先验证本次请求的代理链。若目标不同于本次原始用户，认证主体须能设置该用户名，原始用户须能代理目标。组在提交时确定，目标权限在出队时检查。默认策略拒绝冒充。详见[查询和管理权限](../security/access.md#查询和管理权限)。

自行实现 HTTP 客户端时，在 `X-Trino-Client-Capabilities` 中声明 `SESSION_AUTHORIZATION`。服务端读取首个能力头中的逗号分隔项，区分大小写。成功终页的 `X-Trino-Set-Authorization-User` 给出用户名原文，`X-Trino-Set-Original-Roles` 为 `NONE`。下一次提交用该用户名作为 `X-Trino-User`，保留原来的 `X-Trino-Original-User`，回送 `X-Trino-Original-Roles: NONE`。不要对授权用户名做会话属性的百分号解码。当前只支持无系统角色和单语句事务。

## 相关操作

[会话属性清单](../configuration/session.md) · [HTTP 客户端](../clients/http.md)
