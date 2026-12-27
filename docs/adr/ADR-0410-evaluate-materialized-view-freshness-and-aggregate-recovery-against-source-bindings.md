---
id: ADR-0410
title: "Evaluate materialized view freshness and aggregate recovery against source bindings"
domain: [frontend-mv]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0422
    scope: "Separate definition bindings from policy versions and distinguish named reads from rewrites. Keep rebinding and error attribution."
    link: "ADR-0422-choose-materialized-view-refreshes-from-current-inputs.md"
partially-supersedes:
  - id: ADR-0267
    scope: "Return the original stored definition analysis error on REFRESH. Preserve source and storage facts."
    link: "ADR-0267-mv-publishes-bound-source-and-storage-facts.md"
  - id: ADR-0346
    scope: "Replace only the outer stale classification for REFRESH analysis errors. Preserve the stored SQL and inner diagnostic."
    link: "ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26, source binding, grace and independent state recovery"
code-anchors:
  - "novarocks/maintenance/mv/src/freshness.rs (mv_declaration_difference)"
  - "novarocks/maintenance/mv/src/aggregate_refresh.rs (AggregateRefreshBaseline::require_view_generation)"
  - "novarocks/server/coordinator/src/mv/domain/persistence/mapping.rs (compare_source_mappings)"
  - "novarocks/server/coordinator/src/query_execution/completion_facts/view_storage.rs (prove_view_storage)"
  - "novarocks/connector/iceberg/src/storage_inspector/binding.rs (compare_mapping)"
---

## 问题

Iceberg 的数据快照、SQL 列绑定和聚合状态各自变化时，哪些旧结果仍可读，刷新可以从哪里继续？

## 背景与执行事实

公开视图 V 保存定义。结果表 S 上的发布 P 引用绑定 B，记录源端点与定义版本。聚合刷新先写私有状态表 T，再发布 S。T 的最新快照可能领先于 P，P 也可能仅推进源端点而继续指向同一个 T。

| 变化 | 对结果的影响 |
|---|---|
| 删除列后同名加回 | 快照可以不变。旧文件缺少新字段 ID，按新字段的初始默认值或 NULL 读取，过滤和分组都可能改变 |
| 列调序 | 名称引用可以继续命中原字段，位置别名可能改指另一字段。须在保存的解析环境中分析实际用法 |
| 增加未用列 | 若现有绑定不变，旧结果仍可用。映射新增项是否影响旧行要看已发布端点的 schema |
| 等价整理 | 数据快照推进。可证明从原端点只经过等价整理时仍新鲜，刷新可仅发布进度 |

## 考虑过的选项

- **只比快照或列名，设计否决。** 两者都无法区分同名换 ID，未投影列的名称映射还可能改变等值删除效果。
- **把字段位置和名称固化进 T 的布局，设计否决。** 调序会让可复用的物理状态无法装载，字段同类型换 ID 时真正需要的是重算状态。
- **宽限内一律重新分析，设计否决。** Trino 484 在正宽限内可提前读存储。重新分析会让缺列或目录故障阻断用户已经允许的旧结果。NovaRocks 替换定义可以沿用 S，因此只有当前版本相符才提前返回。
- **跨候选共享完整历史，成本否决。** 这会扩大语句内缓存与授权上下文的管理范围。目前同一来源位置内复用已足以避免映射和谱系重复补齐。

## 裁决

1. **先判定发布资格。** 逐个来源位置核对对象、字段路径、表达式中有序的字段使用、依赖、固定输出与完整名称映射。比较映射时，只有保留原条目且新增 ID 在 From 的 schema 和更早保留的 schema 中都不存在，才允许豁免。缺 From 时按需从原观察补齐一次，完整历史仍无法证明时重新绑定。豁免只影响比较。所有新计算从准备阶段起使用当前 B，每次提交 S 都随结果发布当前 B。
2. **区分入口。** 补充 [ADR-0305](ADR-0305-iceberg-mv-publication-and-query-freshness.md)。系统表报告宽限前结论。绑定失配、定义明确失效和历史断开均为 STALE，暂时不能判断为 UNKNOWN。原生记录损坏、取消和资源失败保持原错误。候选发现依 [ADR-0338](ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md) 和 [ADR-0344](ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md)，单个候选不合格只放弃该候选。仅数据过时可以在宽限内参加改写。
3. **点名读取只计算一次宽限。** 依 [ADR-0398](ADR-0398-compute-materialized-views-as-their-owners.md) 核对读者的 MV SELECT。S 属于 V、P 有效且定义版本一致时，正宽限内直接读 S，免查定义和来源。定义版本变化时必须先证实绑定和历史。宽限从刷新开始算到语句开始。Trino 484 还可能按首次数据变化再判一次。若 10:00 开始刷新，12:00 才追加，12:01 的查询已经超过 NovaRocks 的五分钟宽限。
4. **诊断跟随操作。** 点名 FAIL 报 VIEW_IS_STALE，INLINE 在定义分析失败时保留 INVALID_VIEW 和原因。REFRESH 在重置和发布前返回原分析错误，保留 MV 名、保存的 SQL 和内层位置。固定输出变化仍报 VIEW_IS_STALE。仅这一层分析错误分类替代 [ADR-0267](ADR-0267-mv-publishes-bound-source-and-storage-facts.md) 与 [ADR-0346](ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md) 的旧约定。
5. **窗口按读法投影。** 隐式当前读的 From、To、变化行和局部修复都按当前字段 ID 解释。显式历史快照与私有状态读取保留原 schema。仅历史端点的等值删除键缺投影时，当前端点可读就选完整计算。当前端点自身的读取错误照传。
6. **分别证明 T 和 S。** 沿用 [ADR-0290](ADR-0290-aggregate-mv-state-precedes-result-publication.md) 的提交顺序和 [ADR-0333](ADR-0333-verify-materialized-view-refreshes-within-the-statement.md) 的核验。分组表达式结构进入布局，具体字段由 B 标识。P 失配时，即使 P 仍指向 T 的头，也只按 T 自己的代际、作者绑定、版本和端点判定能否续算。已覆盖 To 就直接完整覆盖 S，否则从可证的 T 继续或重算。原发布仍适用且没有工作时跳过刷新。

## 接受的妥协（诚实记录）

宽限内可以读到按已删除字段算出的旧值。新增映射的历史证据缺失时，即使数据没变也可能完整重算。不同候选可以重复加载历史。分组身份的编码已更改，升级时须删除并重建已有的聚合物化视图，不提供旧布局迁移。

## 何时重新评估

若查询跟踪表明同一张表在多个候选中重复补齐历史成为主要开销，再评估按语句共享观察。若替换定义改为总是创建独立 S，重新评估提前读取的版本条件。支持跨版本升级前，重新确定状态布局迁移与旧记录的读取范围。
