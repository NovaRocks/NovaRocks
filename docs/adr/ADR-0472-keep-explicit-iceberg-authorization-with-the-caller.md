---
id: ADR-0472
title: "Keep explicit Iceberg authorization with the caller"
domain: [provider-spi, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0463
    scope: "USER 在生成用户声明前优先使用调用者显式提供的目录授权。"
    link: "ADR-0463-bind-iceberg-rest-authorization-to-each-reader.md"
related: [ADR-0292, ADR-0334, ADR-0369, ADR-0471]
date: 2026-12-30
provenance:
  - "discussion: 2026-12-29 Trino 484 explicit catalog credentials and worker authorization"
code-anchors:
  - "novarocks/query/statements/src/session.rs (StatementCredentials)"
  - "novarocks/connector/iceberg/src/rest_protocol/auth/oauth2/sessions.rs (RequestSessions)"
  - "novarocks/connector/iceberg/src/metadata_context.rs (IcebergMetadataContext)"
---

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

# ADR-0472：显式 Iceberg 目录授权跟随原调用者

## 问题

Alice 的两条查询可以访问同一快照，却使用权限不同的外部账号。直接读表与经 Alice 自己定义的视图读表也可以有不同的授权。仅凭用户名、组和表版本共享目录授权会混淆两次访问。

## 背景与执行事实

Trino 484 的 HttpRequestSessionContextFactory 解析额外凭据，TrinoRestCatalog.convert 在 USER 下合入调用者凭据和生成的 JWT。Iceberg 1.12.0 的 OAuth2Manager 从中选取一种授权。NovaRocks 的 SQL 入口已有 HTTPS 要求和按名称取 MySQL 登录字段的路径。两种用途允许同名。原始 SQL 身份、有效执行用户和外部账号分别用于代理授权、SQL 权限和目录访问。

## 考虑过的选项

按用户在目录中缓存输入会让授权跨请求存活。把所有字段放进 Session 或 RPC 会扩大接收范围。为目录发明专属键需要用户更改 Trino 客户端输入。采用现有请求头，分别选择登录字段和 FE 私有的目录输入。

## 裁决

沿 [ADR-0334](ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md) 的请求边界分离登录身份和额外输入。沿 [ADR-0369](ADR-0369-authorize-view-bodies-in-their-execution-context.md) 的引用上下文选择目录主体。按 [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) 在各角色独立取得所需授权。

- 已认证请求先检查额外凭据格式，再返回代理拒绝。仅在 HTTPS 入口接受非空项。登记时随请求保管，首次领取后随原语句和必要收尾保管。取消、失败和结束后重放结果不再领取。
- USER 检查生成 JWT 同名冲突。使用 OAuth2 时按直用令牌、客户端凭据、ID 令牌、访问令牌和生成声明的顺序选取。未选中的项不会发出。配置发现仅使用部署身份。初次客户端申请继承父授权及有效参数。续期失败不能切换授权。对象响应按原规则另行选择。
- 同一请求的子会话按目录代次和原读者复用。定义者不继承调用者输入，退出定义者上下文后恢复调用者。最后使用方释放输入及子会话，目录不保留空闲引用。无独立刷新作业。
- 沿 [ADR-0471](ADR-0471-bind-iceberg-storage-credentials-to-the-table-access.md) 按实际路径选择文件授权。原表委派若需客户端输入，FE 在再次申请时沿用原来源，BE 不具备该授权。独立端点按自身授权判定。Worker 激活只接收原有的具名登录投影。

## 接受的妥协

同一句访问的多个目录可能收到同一输入。客户端必须自行分隔不同的接收范围。依赖客户端授权的部分分布式访问会失败。明文非空额外凭据沿用 NovaRocks 的拒绝行为，与 Trino 484 的 HTTP 入口有差异。显式联验入口为 `oauth/explicit-catalog-credentials`。

## 何时重新评估

Trino 改变额外凭据协议、Iceberg 调整授权顺序，或 Worker 获得独立且等价的授权机制时重新评估。
