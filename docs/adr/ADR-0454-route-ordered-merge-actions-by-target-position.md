---
id: ADR-0454
title: "Route ordered MERGE actions by target position and count each selected clause"
domain: [frontend-dml, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0219
    scope: "Replace the single MATCHED action tag with the selected clause ordinal."
    link: "ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Trino 484 Iceberg MERGE and DELETE"
code-anchors:
  - "novarocks/query/table-write/src/execution/mutation_flow.rs (build_merge_match_query)"
  - "novarocks/sql/planner/src/analyzer/write_assignment/merge.rs (merge_inputs)"
  - "novarocks/sql/planner/src/planning/dml.rs (build_merge_change_event_expand)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_change_router.rs (ChangeRouter)"
---

## 问题

同一物理目标行遇到两条来源，分别选中两条不同的 UPDATE 时，怎样保留两个结果，保证原位置只删除一次，并向客户端返回正确计数？

## 背景与执行事实

Trino 484 的 [QueryPlanner](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/QueryPlanner.java) 按目标行和选中子句判重。两条来源都匹配而且都没选中动作，也属于同组。两个未匹配的来源分别有插入资格。V2 和 V3 使用相同的 SQL 规则，旧位置的物化遵守 [ADR-0453](ADR-0453-bind-iceberg-row-changes-to-the-target-version.md)。

## 考虑过的选项

逐条 WHEN 重扫会重复执行来源和条件。只按目标行判重会错误拒绝不同子句。将第二份结果改成 INSERT 会改变逻辑动作和授权含义，两个不同 DELETE 也不能靠丢弃其中一条来计数。

## 裁决

1. 以一次来源与目标的匹配计算有序 CASE。首个适用的 WHEN 输出从 1 开始的原序号，0 保留给未选中动作。分析所有列和权限，用该序号保护每次赋值与转换。更新所需的旧值取自同一条原记录。来源关系和 DELETE 子查询使用请求的默认目录与 Schema，指定分支的目标读取与用户子查询分开绑定。
2. 按文件和位置汇合匹配记录，使用文件、位置和序号三列判重。未匹配行绕过断言。断言之后才丢弃无动作行。相同组出现第二条匹配时沿原错误契约报告 `MERGE_TARGET_ROW_MULTIPLE_MATCHES`，整句不发布。
3. 多个匹配子句可用时，按物理目标分组，按序号降序排出一条有效动作发送旧位置。此顺序不决定哪份新值胜出。所有更新各自写出。V3 对只有一次更新且原 ID 已知的目标保留该 ID，两个或更多更新结果各分配新 ID。即使还有一次删除，也只看更新份数。V2 不分配 ID。
4. 根据 [ADR-0208](ADR-0208-logical-write-counts-and-strict-stream-delivery.md)，路由器先汇总全部有效动作，再用布尔列筛选旧位置的发送。两次不同 DELETE 贡献 2，实际删除一个位置。新值、汇总和确认仍经同一次语句发布。DELETE 子查询只影响筛选，元数据删除继续要求完整谓词证明。

## 接受的妥协（诚实记录）

多个匹配子句会增加窗口计算与重分布。带插入时用独立分布值分散空定位行，结果不依赖这些行的排序。多次更新为每份结果分配新身份，避免出现两个活动行共用一个 ID。跨引擎核对应比较业务列的多重集，另行核对行 ID 变化。

## 何时重新评估

若实际计划显示多子句开销显著，评估在按目标分组时一次产生判重、更新份数和旧位置发送标记。保留重复错误、未选动作、逻辑计数和单次发布语义。
