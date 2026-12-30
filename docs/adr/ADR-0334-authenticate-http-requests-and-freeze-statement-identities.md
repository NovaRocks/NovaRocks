---
id: ADR-0334
title: "Authenticate HTTP requests and freeze statement identities"
domain: [runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0357, ADR-0467]
partially-superseded-by:
  - id: ADR-0362
    scope: "Replace fixed impersonation and query control decisions with system policy. Preserve authentication and frozen statement identity."
    link: "ADR-0362-authorize-original-operations-with-role-local-policies.md"
partially-supersedes:
  - {id: ADR-0203, link: "ADR-0203-client-result-presentation-and-trino-paged-delivery.md", scope: "Local listener and short public URI assumptions in rule 10"}
  - {id: ADR-0217, link: "ADR-0217-sole-trino-entry-and-application-owned-completion.md", scope: "Local client listener, Host restriction and fixed username"}
  - {id: ADR-0282, link: "ADR-0282-role-local-trino-properties-preparation.md", scope: "Listener separation and local client properties"}
  - {id: ADR-0310, link: "ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md", scope: "Announcement TLS trust and forwarding in rule 4"}
date: 2026-12-16
provenance:
  - "discussion: 2026-12-15, primary HTTP and HTTPS client identity"
code-anchors:
  - "novarocks/server/http-security/src/auth.rs (RoleAuthentication)"
  - "novarocks/query/trino-http/src/server.rs (TrinoService)"
  - "novarocks/query/statements/src/identity.rs (StatementIdentity)"
  - "novarocks/connector/types/src/operation_identity.rs (OperationIdentity)"
---

## 问题

一个角色同时接收 SQL、节点公告、探针和管理请求时，哪些操作需要重新认证，哪些身份必须随原语句保持到最后一次交付？

## 背景与执行事实

主 HTTP 与 HTTPS 共享角色的认证配置。FE 持有查询登记、历史与运行环境，BE 只接受本角色的管理读取和公共探针。角色可以在 SQL 就绪前接受公告。一个查询的首次领取、交付及终页确认可能来自不同连接。

| 入口 | 依据 | 有效范围 |
|---|---|---|
| POST 与裸 HEAD | 实际 TLS 和可信转发决定有效协议，再按有序方法取登录名、映射用户、原始用户和有效用户 | HEAD 只验证连接。POST 冻结组、公开地址和请求身份 |
| 查询详情和 SQL 管理 | 按本次请求身份和原记录分别判断查看及取消 | 默认允许跨用户管理。对象权限需另行配置实现 |
| 续页、心跳及协议取消 | 原查询、slug 与 token 配对，再按方法检查页序 | 重放保留提交时的 URI。持有链接只授予相应查询能力 |
| 管理读 | 适用的固定用户优先，其他请求走角色认证 | 固定身份不能提交 SQL。开发诊断另需私有连接和操作授权 |
| worker 公告 | 部署 JWT 与签发进程身份 | 只登记 Control 地址，资格仍由 FE 拉取决定 |
| Provider 调用 | 语句有效用户和组，或明确的后台操作 | REST 和存储认证仍由角色目录提供 |

## 考虑过的选项

- **共用角色主入口，按方法判定（采用）**。沿 Trino 484 的 HTTP 自报、HTTPS 方法链和查询分页模型。按 Jetty 的字段优先级处理多跳信息，保留直连 TLS 事实。边缘应覆盖外部传入的转发头。
- **保留回环 SQL 与固定用户（设计否决）**。监听隔离简单，但远程客户端与角色自报无法表达真实用户，转发时也无法生成一致的公开 URI。
- **每次领取都重建语句身份（设计否决）**。文件变化立即可见，但一个查询会跨越不同的组快照，既有分页客户端也未承诺重发提交头。
- **委托客户端凭据访问存储（待评估）**。可表达外部授权，代价是跨角色委托、刷新与撤销，现有角色本地 catalog 的信任契约不提供这种能力。

## 裁决

1. **按请求认证**。自报允许声明用户名，密码仅在有效 HTTPS 上验证。密码计算由角色独立承担，使用实际 CPU 供给。管理关闭后等待文件与计算退出。普通拒绝按配置继续，认证器故障直接报错。身份映射和两段防冒充通过后才允许登记。
2. **按语句冻结**。会话、查询控制与首次执行取同一登记。SQL 的当前用户和组依赖调用者。业务重提另建语句，物理重发保留原事实。公开 URI 的 JSON 开销计入原页预算，单个监听退出不触发查询服务结算。
3. **按操作传递**。Establish 传递完整有效用户和有序去重组，参与幂等比较。原 RPC 消息及接收预算决定能否接受，超限不截断。清理和结果核验保留操作身份，各阶段仍有独立的停止与期限。
4. **分离信任来源**。自动 HTTPS 由同部署材料验证节点，公开 PEM 和代理按原生根验证目标。仅可信边缘可启用转发处理，转发的公开地址不参与节点发现。

## 接受的妥协（诚实记录）

默认 HTTP 自报只适用于可信网络。仅开启 TLS 仍可允许自报。默认查询管理允许其他已登录用户查看和取消查询，密码验证本身无法提供对象隔离。组变化只影响后续提交。文件刷新存在新旧快照并存开销，长地址和大量组可能触及既有预算。参与请求增加了身份字段，同次部署需要一致版本。

## 何时重新评估

引入访问控制插件、视图所有者身份或组即时撤销要求时，重新核对查询资格与原语句快照。若外部 catalog 要求最终用户委托且提供可验证的凭据交换与撤销机制，再评估跨角色委托。若测量表明密码计算影响查询进度，依据各角色的 CPU 与认证延迟重新评估隔离策略。
