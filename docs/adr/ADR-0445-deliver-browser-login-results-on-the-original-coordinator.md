---
id: ADR-0445
title: "Deliver browser login results on the original coordinator"
domain: [runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0357, ADR-0432, ADR-0444]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Trino CLI and JDBC external authentication"
code-anchors:
  - "novarocks/server/http-security/src/oauth2/callback.rs"
  - "novarocks/server/http-security/src/oauth2/results.rs"
  - "novarocks/server/node-management/src/management_http/listeners.rs"
  - "novarocks/server/coordinator/src/server.rs"
---

# ADR-0445：在发起挑战的协调节点交付浏览器登录结果

## 问题

浏览器可以在另一台机器上完成授权，CLI 和 JDBC 仍须在原终端取得结果。如何让两端独立结束等待，并让关闭 Web UI 的 FE 支持这条路径？

## 背景与执行事实

Trino 484 在同一条 Bearer 挑战中提供浏览器、驱动和作业所需的参数。浏览器只看到随机 UUID 的摘要。驱动用原 UUID 轮询。两端谁先到都合法，浏览器断开也无法证明驱动放弃。原有提供方和 SQL 身份检查见 [ADR-0444](ADR-0444-authenticate-oauth2-access-tokens-at-the-coordinator.md)。

## 考虑过的选项

- **设计否决**　依赖 UI 登录会话会要求两端共享浏览器上下文和 UI 部署。
- **设计否决**　在 SQL 登记处保管原请求会过早登记语句，且驱动在登录后还会重发。
- **采用**　沿用 484 的关联字段和原 FE 短期记录。主监听共享认证服务，浏览器只接收独立结果页。

## 裁决

1. 只有需要 OAuth2 挑战的拒绝响应才生成两条新地址。FE 依据每次请求的可信公开来源保留端口与前缀。握手同时要求连接判定安全且公开协议为 HTTPS。
2. FE 为授权请求签发有受众和期限的 state。先验证回调关联，再写入结果。启用 openid 时以提供方的公钥验证身份令牌，并核对 nonce 与返回的访问令牌摘要。临时 Cookie 使用实际公开回调路径，避免 484 固定路径在代理前缀下无法送达。
3. 首次轮询、删除或发布才建立记录。首个终态保留到创建时刻加挑战时长再加十个 10 秒轮询周期。等待者断开不影响其他等待者。DELETE 只结束待决记录。计时与密钥刷新分别受角色监督，停止时取消等待并收束作业。
4. 授权请求和换码均使用公开回调地址。回调与轮询响应禁止缓存。驱动携带访问令牌重发后才按原策略映射并登记 SQL，浏览器页面不能证明写入成功。

## 接受的妥协（诚实记录）

FE 重启后必须重新登录。共享签名密钥不能共享结果。网关需要把同轮请求送回原 FE。每个回调路径只保留一个 nonce，同一浏览器并发登录可能需要重试。

## 何时重新评估

引入刷新令牌、同时签发 UI 会话或改变网关路由时，重新核对客户端发布顺序、回调来源和 Cookie 作用域。
