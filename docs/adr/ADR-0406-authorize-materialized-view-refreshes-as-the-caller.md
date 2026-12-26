---
id: ADR-0406
title: "Authorize materialized view refreshes as the caller"
domain: [frontend-mv, runtime-role, sql-compiler]
status: active
supersedes: []
superseded-by: null
related: [ADR-0362, ADR-0369, ADR-0398]
partially-supersedes:
  - id: ADR-0398
    scope: "Replace the refresh identity in ruling 1 and all of ruling 2. Preserve authorization on every analysis, creation, reads, transfers, private tables and rewrite checks."
    link: "ADR-0398-compute-materialized-views-as-their-owners.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-25 and 2026-12-26, Trino refresh identity, nested authorization and ownerless sources"
code-anchors:
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_preparation/pure_reader.rs (capture_visible_refresh_analysis)"
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_preparation/definition_access.rs (require_target_owner, check_definition_access)"
  - "novarocks/server/coordinator/src/query_execution/completion_facts.rs (caller_access, complete_view_owners, check_access_record)"
  - "novarocks/sql/planner/src/analyzer/access_columns.rs (CheckSubject, CheckContext, AccessColumns::enter_view)"
  - "novarocks/server/coordinator/src/mv/domain/view_read.rs (usable_refresh_dependency)"
---

## 问题

调度账号刷新别人创建的物化视图时，谁需要源数据的读取权，定义经过普通视图和上游物化视图时又如何判断？

## 背景与执行事实

刷新涉及两项独立授权。执行用户必须能更新目标，还要能按定义读取数据。公开定义保留所有者属性 `trino.run-as-owner`，供查询展开定义时使用。存储结果可用时，查询只检查读者对物化视图的权限。

| 事实 | 来源及用途 |
|---|---|
| 执行用户及其组 | `caller_access` 从语句身份取得提交时的有效用户和组。每次策略检查仍使用当时生效的规则 |
| 进入定义的身份 | 创建和刷新分析没有可供取身份的会话。`CheckSubject::Explicit` 可以携带执行用户，也可以携带某层视图的所有者 |
| 受托要求 | `CheckContext.delegated` 单独记录。显式指定身份本身不要求受托权限 |
| 上游结果是否可复用 | `usable_refresh_dependency` 检查可扫描的快照、可服务的发布和对应的定义版本。复用时无需进入上游定义 |

## 考虑过的选项

- **从执行用户开始，采用。** 与 Trino 484 的[刷新分析](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/analyzer/StatementAnalyzer.java#L735-L769)一致。调度账号需要能读取直接引用的对象。若通过另一个用户的 DEFINER 视图访问基表，由该层所有者提供数据，调度账号无需取得全部基表权限。
- **从目标所有者开始，设计否决。** 可以把源权限集中给创建者，但同一套规则会在 Trino 拒绝时允许刷新，也会在调度账号有权而创建者失权时拒绝刷新。
- **同时检查两人，设计否决。** 多检查一次所有者限制了可用的调度账号组合，比 Trino 更严，无法替代嵌套视图本身的受托检查。
- **按配置选择起点，设计否决。** 同一份权限规则会随部署开关改变含义，用户无法单凭 SQL 和规则判断应向谁授权。

## 裁决

本条取代 [ADR-0398](ADR-0398-compute-materialized-views-as-their-owners.md) 裁决 1 的刷新身份和裁决 2。创建、点名读取、转让、私有表和改写的规则沿用原裁决。

1. **先检查目标操作。** 普通刷新、强制全量、重建存储和 `EXPLAIN REFRESH` 需要目标的 `UPDATE`。改变分区需要 `OWNERSHIP`。目标缺少所有者属性时返回 `NOT_SUPPORTED`。属性存在但值为空白时允许刷新。无需为目标所有者取组。
2. **每轮分析都从执行用户的普通权限开始。** `capture_visible_refresh_analysis` 通过准备阶段的 I/O 请求完成所需的组查询和策略检查。重建后重新分析也要授权。即使结果新鲜、无需写入也不能免检。Trino 在分析中标记是否跳过，稍后核对列权限。NovaRocks 先校验本轮访问记录，再决定是否跳过。
3. **先检查输出，再决定是否进入定义。** 可复用的上游结果只要求当前身份能读所用输出列。需要展开时，按 [ADR-0369](ADR-0369-authorize-view-bodies-in-their-execution-context.md) 逐层切换。INVOKER 和缺少所有者属性的上游物化视图都继承当前身份及受托要求。DEFINER 使用该层所有者和当前组，同名也解析组。异名或外层已经受托时要求受托权限。空白所有者不能用于展开。收集来源元数据和选择物理扫描都不改变授权身份。
4. **按被拒绝的访问报告错误。** 普通读取被拒时沿用查询的错误。受托权限不足时指出该层视图所有者。保存的 SQL 位置不属于提交的刷新语句，检查前将访问记录的位置置为 `SYNTHETIC`。拒绝授权不使定义失效。

## 接受的妥协（诚实记录）

- 能替换目标定义或其直接引用的 INVOKER 视图的人，可以改变刷新账号下次要读的表。若中间有 DEFINER 视图，则由进入 INVOKER 的身份承担访问检查。部署者要限制定义的修改权和物化结果的读者范围。
- 转让目标所有者不影响在途刷新。替换定义与发布结果分开提交，并发的旧刷新可能在新定义生效后才发布。正宽限内的读者仍可能读到旧结果。需要立即停止访问时撤销读取权。
- 首次授权失败不会改写存储。重建清空存储后，若新一轮分析遇到规则收紧或授权服务不可用，旧结果不会恢复。恢复权限或服务后需要重新刷新。
- 两端的检查起点一致，进入的层数可能不同。Trino 484 在解析缺所有者的上游时就拒绝，NovaRocks 保留普通读取语义。上游过期后，NovaRocks 仍可能复用符合版本的发布。Trino 在宽限内可复用，超出宽限后按 `INLINE` 展开或按 `FAIL` 拒绝。NovaRocks 还保留创建时的默认名称解析上下文，并支持 Iceberg 物化视图改变分区。

## 何时重新评估

- 接入行过滤和列掩码时，按每层实际身份应用策略，接受更换刷新账号可能改变结果行和列值。届时复核受策略影响的结果能否参与改写、增量维护和私有表读取。不能假设所有获准的用户会算出相同行。
- 上游复用条件改变时，按结果能否代替展开定义重新核对检查停止的位置，分别覆盖宽限内、超出宽限和从未刷新的来源。
- 若跨对象提交能同时约束公开定义和结果版本，重新评估并发替换后旧结果的可见窗口。
