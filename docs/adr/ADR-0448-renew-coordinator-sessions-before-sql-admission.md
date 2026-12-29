---
id: ADR-0448
title: "Renew coordinator sessions before SQL admission"
domain: [runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0444, ADR-0447]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Trino interactive session renewal"
code-anchors:
  - "novarocks/server/http-security/src/oauth2/session.rs"
  - "novarocks/server/http-security/src/oauth2/refresh.rs"
  - "novarocks/server/http-security/src/auth.rs"
  - "novarocks/query/trino-http/src/routes.rs"
---

# ADR-0448：在 SQL 受理前续期协调节点会话

## 问题

驱动在取下一页或提交下一条 SQL 时，访问令牌都可能刚刚过期。哪些操作需要新的身份？谁持有续期材料，谁负责重发？

## 背景与执行事实

[提供方认证](ADR-0444-authenticate-oauth2-access-tokens-at-the-coordinator.md)按当前请求取主体并映射用户。[浏览器登录](ADR-0447-deliver-browser-login-results-on-the-original-coordinator.md)允许驱动收到挑战后轮询原协调节点。Trino 484 的外部认证客户端还认识只带轮询地址的挑战。授权码换回的访问令牌、刷新令牌、协调节点会话和查询链接各自有独立的生命期。

## 考虑过的选项

- **设计否决**　把刷新令牌放在语句登记表中，由服务端续期并重放。连接检查没有原语句，写入也不能由驱动和服务端分别决定重发。
- **成本否决**　建立分布式会话表可以串行处理多端轮换，但会增加共享存储、跨节点协调和清理。Trino 允许各客户端独立续期，现有协议可以表达各次结果。
- **采用**　协调节点签发加密 Bearer，继续由驱动取得新材料并重发。原查询沿用已登记的链接和执行身份。

## 裁决

1. `SessionCodec` 由角色使用实际节点版本初始化。启用刷新后，用独立 AES 密钥和 JOSE 库签发紧凑 JWE。签发时重新读取指定主体。内层授权结果可供不同消费者分别签发，每次签发单独计算期限。
2. `Provider::inspect` 先验证外层会话的保护、签发者、受众与期限。原生访问令牌只走提供方验证。尚有效的会话也要重新检查内层凭据和当前主体，映射拒绝不触发刷新。该材料只用于 FE 登录，不进入 Worker、Connector 或目录授权。
3. `RoleAuthentication` 在有序认证链没有成功后才请求续期，先检查公开 HTTPS。协议拒绝或无效的返回令牌交付脱敏错误。传输、解析或再签发失败时重新给出完整挑战。续期成功也只交付新会话，本次请求不进入 SQL。驱动重发后重新判断身份和权限。
4. `Continuation` 沿用原链接的校验与保留规则，不请求提供方。按查询 ID 的独立读写仍检查当前访问者。作业凭据由客户端管理。

## 接受的妥协

随机密钥在重启后丢失。密钥、版本、受众或签发者变化都可能要求重登。会话编码为产品私有格式，代理必须能容纳实际请求头。并发调用可各自使用同一旧刷新令牌，单次轮换可能只允许其中一个成功。共享缓存也可能让客户端略过一次轮询。单个消费者的后续失败不能撤回已经交付的结果。

## 何时重新评估

需要跨版本延续会话、跨节点共享尚未交付的结果或对多个消费者提供统一撤销时，重新评估密钥轮换、状态归属和重放契约。
