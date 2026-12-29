---
id: ADR-0458
title: "Authorize session changes as the original user"
domain: [runtime-role, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
related: [ADR-0334, ADR-0362, ADR-0410]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Trino session authorization and connection reuse"
code-anchors:
  - "novarocks/server/http-security/src/auth.rs"
  - "novarocks/query/statements/src/service/statement_session/authorization.rs"
  - "novarocks/query/trino-http/src/request.rs"
  - "novarocks/query/trino-http/src/registry.rs"
---

# ADR-0458：按本次请求的原始用户判断 SQL 会话授权

## 问题

代理账号代 Alice 提交 SQL。Alice 切换为 reporter 后又尝试切换为 analyst。谁有权做第二次切换？如果命令在排队时权限变化，何时决定？

## 背景与执行事实

Trino 484 驱动在提交时分别选择有效用户和原始用户。授权用户优先于会话用户，后者优先于连接用户。原始用户名只取后两者。没有配置这两个名字时，请求可能省略原始用户。驱动可以复用 HTTP 连接，也可以跨连接取页。

## 考虑过的选项

- **设计否决**　在 FE 按连接记录首次登录用户。连接和会话的生命周期不同，省略原始用户时也会错误地沿用上次身份。
- **设计否决**　收到请求时预先应用目标身份。这会改变命令自己的准入、队列与归属，还可能在取消后留下错误状态。
- **采用**　驱动保存成功结果，FE 每次核对代理链。以原始用户判断 SET，以当前有效用户执行和记录命令。

## 裁决

1. 认证层按同一次组快照完成原有代理检查。语句保留原始用户名、原始组和认证主体。原始用户名缺省时取本请求的有效用户。有效用户的组仍用于选队列和查询授权。
2. SET 和 RESET 经过原有的数据定义语句准入，要求客户端声明 `SESSION_AUTHORIZATION`。出队后，若目标与原始用户名不同，以提交时原始用户和组调用当前策略服务，依次检查主体设置目标名与原始用户代理目标的权限。两项检查均可被取消。
3. SET 到原始用户名仍产生设置效果。RESET 只要求当前请求合法且客户端能处理变化。两者都不修改当前会话的执行身份，不向目标用户分配目录凭据。
4. 成功结算后，HTTP 终页保留互斥的设置或重置效果，重放同一页不再判权。失败不发变更头。驱动在下一次提交应用变化。已有查询的归属、结果链接和取消权限不受切换影响。

## 接受的妥协

连接池必须确认 RESET 成功才能复用连接。未配置连接用户和会话用户时，切换后的下一条 SET 可能以 reporter 为原始用户。当前仅支持无系统角色的 NONE 往返，不能原样经 HTTP 用户头回传的名字在交付时失败。

## 何时重新评估

引入系统角色、多语句事务或服务端持久会话时，重新核对原始角色、事务边界及客户端与服务端的状态归属。
