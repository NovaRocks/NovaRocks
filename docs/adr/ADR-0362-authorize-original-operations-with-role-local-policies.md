---
id: ADR-0362
title: "Authorize original operations with role-local policies"
domain: [runtime-role, distributed-query-lifecycle, configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0010, ADR-0217, ADR-0357, ADR-0369, ADR-0396]
partially-superseded-by:
  - id: ADR-0396
    scope: "The role-wide materialized view refusal in decision 5. Keep original-operation checks, policy composition and authorization before rewrite discovery."
    link: "ADR-0396-compute-materialized-views-as-their-owners.md"
partially-supersedes:
  - id: ADR-0102
    scope: "Replace same-principal control with effective owner and operation-specific grants. Preserve original cancellation and actual exit."
    link: "ADR-0102-mysql-kill-connection-lifecycle-ownership.md"
  - id: ADR-0334
    scope: "Replace fixed impersonation and query control decisions with system policy. Preserve authentication and frozen statement identity."
    link: "ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md"
  - id: ADR-0335
    scope: "Check EXECUTE before parsing on first receipt and KILL outside query locks. Preserve admission, original decisions and settlement."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
date: 2026-12-21
provenance:
  - "discussion: 2026-12-21, authorization of SQL, metadata and query control"
code-anchors:
  - "novarocks/security/access-control-rules/src/manager.rs (AccessControlManager)"
  - "novarocks/security/access-control-rules/src/refresh.rs (RuleReader)"
  - "novarocks-server/library/src/roles/authorization.rs (RuleServices)"
  - "novarocks/server/coordinator/src/query_execution/completion_facts.rs (check_relation_access)"
  - "novarocks/server/coordinator/src/mv/domain/rewrite_prep.rs (freeze_materialized_view_fact_with_ports_async)"
---

## 问题

当规则会刷新、语句会改写且查看者可能不同于提交者时，谁在什么时刻用哪个身份授权？

## 背景与执行事实

| 时点 | 身份和对象 | 执行者 |
|---|---|---|
| 角色启动 | 系统插件按部署顺序加载。FE 加载每个 Iceberg 实例，BE 不取实例文件 | RuleServices 在监听前准备，角色的主 HTTP 和 HTTPS 共用服务 |
| 提交和领取 | 认证主体、映射用户、原始用户和有效用户可各不相同。语句登记保存有效身份和组 | HTTP 检查设置用户和两段冒充。首次领取在解析前检查 EXECUTE，保留已登记的失败 |
| 分析和执行 | 原引用含谓词、排序、嵌套字段的顶层列和展开后的列。命令另有操作目标 | FE 在原绑定上检查。Connector 只负责本实例，BE 执行已有授权的工作 |
| 枚举和点名 | 对象可见、读取数据、查看定义是不同权限 | 枚举逐层缩小集合，再为可见列编号。点名按原动作检查 |
| 详情和取消 | 当前请求的有效用户与原查询的有效用户名 | 本人按用户名匹配。跨用户 VIEW 与 KILL 独立。SQL 过程还要通过本句和过程检查 |

[唯一客户端入口](ADR-0217-sole-trino-entry-and-application-owned-completion.md)和[目录认证与验签](ADR-0357-own-directory-logins-and-verification-keys-per-role.md)保留原职责。[早期取消接口](ADR-0010-explicit-query-cancellation-surface.md)已由[原查询控制](ADR-0102-mysql-kill-connection-lifecycle-ownership.md)取代。

## 考虑过的选项

- **按原操作异步检查，采用。** 对齐 Trino 484 的系统与实例组合、按需刷新和按所有者过滤。Rust 调用方显式等待，远端延迟落在触发该次检查的请求。实例在启动时就做初装，比可能推迟到首次使用的代理更早暴露错误，避免对外就绪后才发现整份策略无效。
- **在物理扫描检查，设计否决。** 可以复用扫描列集合，但优化能消掉原引用或选择其他表。元数据计数和空结果也可能完全不扫描。
- **在登记时保存整条规则链，设计否决。** 可以保证句内一致，却会让排队期间已撤销的权限继续控制后续检查，无法覆盖查询完成后的其他读者。
- **[按视图 owner 委托执行](ADR-0369-authorize-view-bodies-in-their-execution-context.md)，待评估。** 可以保留物化视图加速，但需要能识别持久 owner、核对授权链和来源。当前显式限制相关数据操作。

## 裁决

1. **分离认证和授权。** [认证和语句身份](ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md)继续决定登录与登记。组按有效用户获取。管理读对固定用户也检查系统信息读。按 ID 控制使用当次请求身份，续页和重放沿原协议。
2. **独立检查逐项通过。** AccessControlManager 按序检查系统链，再检查解析至本次 catalog 的实例策略。枚举取交集。声明决定目录版本，规则刷新不改变放置资格。策略组件区分权限拒绝、来源故障和不支持。
3. **锁外等待。** 每份 FILE 在一次检查或批量过滤内固定已加载的规则。到期的调用共享读取，失败直接传播，后续可重试。查询控制不持登记锁等待，返回后按原 ID 和实际状态处理。[语句准入和结算](ADR-0335-admit-statements-once-and-release-on-consumption.md)仍由原语句完成。
4. **按语义对象授权。** 优化前检查原始读，写目标、过程和函数分别检查。路径列独立授权，物理元数据关系检查自己的列。清单保留可见对象的定义和已知存储名，敏感系统列由系统策略保护。实例策略不能代替系统列授权。
5. **限制未具备委托身份的物化视图。** 任一系统或 Iceberg 实例使用文件或只读策略，全 FE 在原权限通过后拒绝物化视图和其受管存储的数据读、创建、刷新与重算。基表读跳过候选发现。保留披露、删除和对账。

## 接受的妥协（诚实记录）

同一句的两次检查可看到不同版本。节点也会先后刷新。到期检查依赖来源的可用性，加载失败不能回退。系统 file 暂无分支管理能力。任一无关目录的限制策略也会暂停其他目录的物化视图加速。可见定义可能包含不可发现的源名，部署者须分别控制清单和对象可见性。

## 何时重新评估

具备持久 owner、受托读取和存储归属的完整核验后，按直接读取、刷新和自动改写分别验证，再替换统一限制。若需对已在执行的查询撤权，先明确执行中断、已发送写入和已发布结果各自的语义，再调整检查时点。
