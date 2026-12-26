---
id: ADR-0398
title: "Compute materialized views as their owners"
domain: [frontend-mv, runtime-role, sql-compiler]
status: active
supersedes: []
superseded-by: null
related: [ADR-0294, ADR-0333, ADR-0338, ADR-0362, ADR-0369]
partially-supersedes:
  - id: ADR-0362
    scope: "Remove the role-wide materialized view refusal in ruling 5. Preserve original-operation checks, policy composition and authorization before rewrite discovery."
    link: "ADR-0362-authorize-original-operations-with-role-local-policies.md"
  - id: ADR-0369
    scope: "Replace the reserved refresh entry and the retained materialized view restriction in ruling 1. Preserve nested view checks, delegated grants and owner transfers."
    link: "ADR-0369-authorize-view-bodies-in-their-execution-context.md"
partially-superseded-by:
  - id: ADR-0407
    scope: "The refresh identity in ruling 1 and all of ruling 2. Preserve authorization on every analysis, creation, reads, transfers, private tables and rewrite checks."
    link: "ADR-0407-authorize-materialized-view-refreshes-as-the-caller.md"
  - id: ADR-0413
    scope: "The unrestricted candidate eligibility in ruling 6. Preserve authorization of the original query before rewrite discovery."
    link: "ADR-0413-apply-row-filters-and-column-masks-at-relation-boundaries.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-23 and 2026-12-24, materialized view owners, refresh identity and ownerless views"
code-anchors:
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_preparation/definition_access.rs (require_target_owner, check_definition_access)"
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_preparation/pure_reader.rs (capture_visible_refresh_analysis)"
  - "novarocks/server/coordinator/src/query_execution/completion_facts.rs (check_access_record)"
  - "novarocks/server/coordinator/src/query/mv_action/control/source/public_ddl.rs (check_transfer)"
  - "novarocks/connector/iceberg/src/catalog_control/catalog_mutation/view_authorization.rs (transfer_materialized)"
---

## 问题

物化视图保存的是谁有权看到的数据？刷新、查询、展开定义和更换所有者时，分别检查哪个用户？

## 背景与执行事实

一个受管物化视图由公开 Iceberg 视图、存储表和可选的聚合状态表组成（[ADR-0294](ADR-0294-iceberg-materialized-views-bind-public-definitions-to-private-storage.md)）。定义不允许依赖调用者的会话，所以同一定义由任何获准的用户计算，得到的行相同。权限检查只决定放行或拒绝。

| 事实 | 保存在哪里 | 由谁决定 |
|---|---|---|
| 所有者 | 公开视图的属性 `trino.run-as-owner` | 创建或替换语句的有效用户，与定义在同一次提交写入 |
| 所有者的组 | 不保存 | 语句首次读到公开视图时，从登录使用的组来源取一次 |
| 检查身份的范围 | 语句内按公开视图的 UUID 和版本固定 | 转让不改版本，替换会改。重新分析遇到新版本时重新确定 |
| 等待组和策略 | 创建和刷新准备只能在具名 I/O 请求处挂起 | `definition_access.rs` 通过这些请求等待 |
| 存储结果是否可用 | 发布记录、版本和宽限 | 目录事实阶段，早于是否进入定义的判断 |

刷新会多次分析定义。首次分析之外，替换后的首次刷新会先重建存储表再分析一次，改变分区和 `EXPLAIN REFRESH` 也会分析。漏掉任何一次检查，都会让没有权限的刷新写入数据。

## 考虑过的选项

- **按所有者检查刷新，只要求普通读取权，采用。** 刷新结果由定义和所有者决定，换人触发不改变写入的行，也不把行返回给触发者。对照 Databricks 和 Redshift 的物化视图，刷新均使用所有者的权限。
- **按发起刷新的用户检查，设计否决。** 这是 Trino 484 的行为。同一物化视图能否刷新取决于谁触发，调度账号因此需要全部基表的权限。
- **刷新要求所有者有受托权限，设计否决。** 能限制所有者把数据转给别人，但所有者本来就可以用 `CREATE TABLE AS` 做到。多出的要求只增加配置，没有新的保护。
- **读取存储结果时也检查所有者，设计否决。** 能在所有者失权后立即停止旧结果，却让每次读取都分析定义权限并依赖组来源。Trino 484 只检查读者。
- **记录每次发布的计算用户，转让后全量重算，设计否决。** 定义与会话无关，换所有者不改变结果。引入行过滤或列掩码后前提不再成立，见重评条件。
- **按存储表反查物化视图再授权，设计否决。** 直接读取私有表时能得到更严的保护，但每次读表都要反查归属。按表名写规则可以达到同样目的。
- **没有所有者时按调用者刷新，设计否决。** 可以免去旧对象的一次转让，却让同一对象的数据来源随调用者变化。

## 裁决

1. **每次分析都检查。** 创建和替换按语句用户的普通权限检查。刷新、`EXPLAIN REFRESH`、重建存储和改变分区按所有者的普通权限检查。分析函数返回结果之前完成检查，调用者拿不到未检查的分析。拒绝不会把定义判为失效。
2. **一句只用一个所有者。** 首次读到的所有者和组在本句内沿用。转让不影响在途刷新。视图版本改变后重新确定，不沿用旧身份。没有所有者时返回 `NOT_SUPPORTED`，空白所有者返回 `PERMISSION_DENIED`，都不分析定义，也不改用调用者。
3. **可用的结果只检查读者。** 不进入定义，也不取所有者的组。需要展开时，按 [ADR-0369](ADR-0369-authorize-view-bodies-in-their-execution-context.md) 的 DEFINER 规则进入。`CREATE VIEW`、`DESCRIBE INPUT` 和 `DESCRIBE OUTPUT` 与查询使用同一可用性判断。
4. **转让只改所有者属性。** 以视图 UUID 为条件提交，适用于任何物化视图，包括其他引擎创建的和没有所有者的。不清空结果，不改版本，不触发重算。未知结果如实报告。
5. **私有表按普通表授权。** 读取存储表和状态表只匹配表规则，写保护仍由受管对象检查负责。
6. **先授权原查询，再找改写候选。** 改写不增加也不代替检查。任何策略下都可以使用候选。

## 接受的妥协（诚实记录）

- 读者的查询在结果可用时成功，过期后可能因所有者没有受托权限而被拒。Trino 484 相同，但它省略宽限时不过期，NovaRocks 默认零宽限，更容易遇到。文档建议授予 `GRANT_SELECT`。
- 所有者失去基表权限后，旧结果仍可读。需要停止访问时收回读者的权限。
- 替换不能立即撤权。与替换并发的旧定义刷新可能在新定义生效后写入，正宽限内的点名读取会看到它。
- 重建存储后规则收紧，语句失败时结果已清空，需要恢复权限后重新刷新。
- 替换与转让没有共同的版本条件，以最后提交为准。能写目录元数据的客户端可以指定任意所有者。
- INVOKER 上游视图的维护者能决定下次刷新用所有者的权限读什么。部署者须让同样可信的人管理上游。
- 刷新身份与 Trino 484 不同。同一份规则可能只在一个引擎上允许刷新。

## 何时重新评估

- 引入行过滤或列掩码时，同一定义由不同用户计算会得到不同的行。届时须在禁止受策略保护的表和按所有者重算之间选择，并重新审视私有表的读取。
- Connector 开始按用户选择凭据时，复核刷新读取使用的身份。
- Trino 采用所有者刷新，或 Iceberg REST 支持对视图版本和旧所有者作条件提交时，重新比较权限要求和转让条件。
- 出现按归属保护私有表的实际需求，且表规则不能满足时，再评估反查归属。
