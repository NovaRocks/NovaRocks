---
id: ADR-0369
title: "Authorize view bodies in their execution context"
domain: [sql-compiler, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
related: [ADR-0117, ADR-0362]
partially-superseded-by:
  - id: ADR-0396
    scope: "The reserved refresh entry and the materialized view restriction kept in ruling 1. Preserve nested view checks, delegated grants and owner transfers."
    link: "ADR-0396-compute-materialized-views-as-their-owners.md"
date: 2026-12-22
provenance:
  - "discussion: 2026-12-22, view execution identities and Iceberg REST owner transfers"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/access_columns.rs (AccessColumns::enter_view)"
  - "novarocks/query/statements/src/admitted_query_context.rs (ViewOwners::resolve)"
  - "novarocks/server/coordinator/src/query_execution/completion_facts.rs (complete_view_owners, check_access_record)"
  - "novarocks/connector/iceberg/src/catalog_control/views.rs (execution_mode)"
  - "novarocks/connector/iceberg/src/catalog/view_request.rs (ValidatedViewReplace::prepare)"
  - "novarocks/connector/iceberg/src/catalog_control/catalog_mutation/view_authorization.rs (prepare)"
---

## 问题

视图逐层嵌套时，谁能读取视图、谁有权提供源数据、谁决定表函数读取的对象，所有者变更又从何时生效？

## 背景与执行事实

语句登记保存有效用户（读者）和提交时的组。读者、视图所有者（owner）和访问湖的服务身份可以各不相同。普通视图的执行模式决定检查定义时用谁的权限。执行模式中的所有者和文件规则中的对象管理权限 `OWNERSHIP` 分别管理，转让不会改写规则文件。

| 事实 | 来源与用途 |
|---|---|
| 视图定义、输出列、默认目录和执行模式 | Iceberg 从同一份元数据解释。本地视图在[进程内注册表](ADR-0117-local-view-registry-is-process-runtime.md)一次更新，FE 重启后清空 |
| 检查身份与受托要求 | SQL 的 `CheckContext` 分别保存两项。每处引用的 `AccessRecord` 还保留关系和列或函数，以及定位用的源码位置 |
| 组 | FE 在 `complete_view_owners` 使用与登录相同的组来源。`ViewOwners::resolve` 按本句和用户名共用结果。读取失败沿来源故障返回 |
| 授权 | 分析完成后、优化前，FE 按记录顺序调用 `check_access_record`。沿用[原操作授权](ADR-0362-authorize-original-operations-with-role-local-policies.md)的系统与实例策略、等待和刷新规则 |
| 执行 | 普通视图不改变语句归属、Connector 请求身份或 BE 执行身份。Iceberg 用各角色的目录和存储凭据 |

`alice` 读 `etl` 的 DEFINER 视图时，先查 `alice` 对视图输出列的权限，再查 `etl` 能否将源数据提供给他人。即使内层又是 `etl` 的视图，最终受益人仍是 `alice`。只比较相邻两层的名字会在第二层丢掉受托要求。

## 考虑过的选项

- **按引用传递检查身份和受托要求，采用。** 对齐 Trino 484 的嵌套规则。分析器保留原始访问顺序，协调器可以在同步分析结束后等待远端策略。
- **所有者只需自己能读，设计否决。** 配置简单，但任何能读敏感表又能建视图的人都能借视图把数据给别人。普通读取不包含转授权。
- **表函数参数始终取读者会话，设计否决。** 便于解释 `CURRENT_USER`，却允许读者通过切换当前 Schema 改变所有者将读取的同名表。Trino 484 在分析时也按视图层会话求这些参数。
- **在展开时同步完成授权，设计否决。** 能对齐 Trino 对视图内表函数的错误顺序，但会让同步 SQL 分析承担外部策略等待，打破分析与异步 I/O 的分工。
- **单独签名或限制所有者属性，设计否决。** 能限制属性篡改，却无法防止同一写入者修改视图 SQL。与 Trino 共享视图时，信任边界覆盖定义和属性的写入权限。
- **转让 INVOKER 时顺带改为 DEFINER，设计否决。** 少一次显式替换，却会在只打算换人的操作中改变所有读者的授权来源。
- **物化视图计算和逐操作的 Connector 身份，待评估。** 刷新需要稳定的计算身份。普通视图授权不提供存储归属和刷新结果的证明。

## 裁决

1. **先检查视图，再进入定义。** 按进入前的上下文记录视图输出列，按下表进入定义，退出时恢复父层。比较用户名区分大小写。派生元数据关系沿用进入前的上下文。

   | 入口 | 检查用户 | 组 | 受托要求 |
   |---|---|---|---|
   | 普通语句、创建或替换视图 | 语句有效用户 | 提交时固定 | 否 |
   | DEFINER 视图体 | 本层所有者 | 本句首次获取该所有者时的当前组，即使与读者同名 | 外层已有要求，或用户名与进入前不同 |
   | INVOKER 视图体 | 沿用上一层 | 沿用上一层 | 沿用上一层 |
   | 物化视图刷新（预留的计算入口） | 物化视图所有者 | 所有者当前组 | 否 |

   最后一行约定未来的起点。当前仍保留 ADR-0362 对物化视图的限制。权限规则表达式若另指定执行用户，也应分别区分依赖检查和读者表达式求值。

2. **受托权限逐项检查。** 普通读表和调用目录函数分别要求 `SELECT`、`EXECUTE` 或相应受托权限。受托时分别要求 `GRANT_SELECT`、`GRANT_EXECUTE`。系统文件对受托读表至少要求源目录为 `all`，其余三种至少为 `read-only`。列限制仍有效。分析成功后按原引用顺序检查，拒绝返回 `PERMISSION_DENIED`，不换身份重试。

3. **选取对象和检查使用同一身份。** 普通表达式的用户、组、当前目录和 Schema 来自读者。清单的行可见性也按读者。分析时求值的表函数参数取本层检查用户和组、视图保存的目录和 Schema，其余会话事实沿用原语句。视图内 `table_changes` 按视图和检查身份准备参数与返回列，逐次展开时再记录函数和目标表完整返回列的访问。直接调用仍先查函数执行权。

4. **定义和模式一同发布。** 缺省 DEFINER，所有者取创建或替换语句的有效用户。Iceberg 的 `trino.run-as-owner` 存在即为 DEFINER，按原文取用户名，缺失即为 INVOKER。空白值无法构成用户身份，NovaRocks 拒绝读取。替换为 INVOKER 总在同一次提交中删除属性，即使读取时属性不存在。已有普通视图遇到 `IF NOT EXISTS` 只检查目标创建权限，保留定义和模式。

5. **转让只更新所有者。** 仅支持 DEFINER 转给用户。核对对象、目标用户形式、转让权限和执行模式，目标同名时无需提交。REST 提交只改所有者属性，不改定义或视图版本。未知结果按原事实报告。已观察定义的语句保留当时的所有者。部署者须限制所有可写视图元数据的客户端，并在共享目录的引擎间统一用户名。

## 接受的妥协（诚实记录）

- 同一视图的投影和表函数参数中的 `CURRENT_USER` 可能不同。Trino 484 每次展开重新获取所有者的组，NovaRocks 在一句内复用，保证参数和检查使用相同的组。期间刷新组数据，两边可能短暂不同。
- 视图内 `table_changes` 的拒绝可能在 Trino 484 先报 `INVALID_VIEW`，NovaRocks 在分析后先查视图。分析错误仍可能披露定义内的源名。
- REST 的 UUID 条件能阻止改到删除后同名重建的对象，不能断言版本或旧所有者仍相同。转让请求准备好后，另一方先提交 INVOKER 替换，转让仍可能随后成功，使新定义按新的 DEFINER 执行。运维须串行变更，随后核对模式、所有者和实际读取。`SHOW CREATE VIEW` 只显示模式，无法证明所有者。
- Trino 484 替换为 INVOKER 时会保留已有属性。混用引擎时需用 NovaRocks 替换或删除后重建，否则两边仍按 DEFINER 读取。

## 何时重新评估

- 物化视图具备持久所有者、存储归属及计算身份时，分别验证刷新、读取、改写与普通视图嵌套，再决定如何解除物化视图限制。Connector 开始按用户选择凭据时，复核逐操作身份。
- 接入无法控制元数据写入方的目录时，重新评估按目录禁用委托或验证整份定义的方案。
- REST 支持对视图版本和原所有者作条件提交，或部署需要并发变更且不能串行时，重新评估提交条件。共享引擎改变属性删除行为时，复核模式切换与操作指引。
