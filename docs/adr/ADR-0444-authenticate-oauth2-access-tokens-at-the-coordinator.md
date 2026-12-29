---
id: ADR-0444
title: "Authenticate OAuth2 access tokens at the coordinator"
domain: [runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0334, ADR-0357, ADR-0362]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 OAuth2 access tokens and client credentials"
code-anchors:
  - "novarocks/server/process/src/deployment_config/http/oauth2.rs"
  - "novarocks/server/http-security/src/oauth2/mod.rs"
  - "novarocks/http-access/src/security.rs"
  - "novarocks/query/trino-http/src/routes.rs"
---

# ADR-0444：由协调节点验证 OAuth2 访问令牌

## 问题

JWT 与 OAuth2 都接收 Bearer。怎样让 Trino 作业客户端找到配置的授权服务，并让原有 SQL 权限只作用在一次确定的身份上？

## 背景与执行事实

Trino 484 作业客户端使用第一条 Bearer 挑战。JWT 提供类型，OAuth2 提供令牌地址与 scope。仅按 scheme 去重会改变方法顺序的含义。授权检查沿用 [ADR-0362](ADR-0362-authorize-original-operations-with-role-local-policies.md)。

## 考虑过的选项

- **设计否决**　在 SQL 请求解析中交换令牌会让应用持有作业秘密，也无法覆盖管理请求。
- **设计否决**　用同一个 JWT 验证策略处理两种方法无法表达不透明令牌和 UserInfo，也混淆了两者的受众规则。
- **采用**　由 FE 的 HTTP 认证服务解释 OAuth2。复用传输与签名验证，为两种方法保留各自的声明判据。

## 裁决

1. 预检只准备静态输入。启用的 FE 在主监听启动前完成发现，将同一个提供方交给两个监听。静态和发现模式分别解释退出端点。SQL 登录不访问该地址。
2. 有效 HTTPS 依次尝试已选方法。按完整挑战内容去重，保留首现顺序。UserInfo 的失败不会改用本方法的本地验签。取到声明后仍要成功映射主体。映射成功后原有判权只执行一次。
3. 语句按 [ADR-0334](ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md) 固定身份和组，记录 OAuth2 来源。凭据留在请求和提供方，Worker、Connector 和执行计划不接收 SQL 令牌。

## 接受的妥协（诚实记录）

UserInfo 增加请求延迟且依赖 IdP 可用性。本地验签使用缓存的公钥，撤钥传播受刷新时机影响。静态地址和实际服务的可用性无法由离线预检证明。

## 何时重新评估

增加浏览器登录、可刷新的会话令牌或界面独立使用提供方时，复核持有者和挑战发布时机。
