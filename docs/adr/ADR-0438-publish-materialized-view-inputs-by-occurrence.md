---
id: ADR-0438
title: "Publish materialized view inputs by occurrence"
domain: [frontend-mv, provider-spi]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0262
    scope: "Replace the full refresh and repartition snapshot pair. Keep write ownership and cleanup."
    link: "ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md"
  - id: ADR-0268
    scope: "Publish one replacement snapshot. Keep main CAS, operation attribution and unknown results."
    link: "ADR-0268-iceberg-mv-converges-from-the-original-commit.md"
  - id: ADR-0305
    scope: "Replace storage dependencies and snapshot lookup. Keep paired publication and result counts."
    link: "ADR-0305-iceberg-mv-publication-and-query-freshness.md"
  - id: ADR-0428
    scope: "Resolve upstream names from public view versions. Keep visibility, NULL and empty sets."
    link: "ADR-0428-resolve-upstream-materialized-views-from-state-bindings.md"
  - id: ADR-0430
    scope: "Replace current-only reads, recursive storage edges and skip decisions. Keep grace and state continuation."
    link: "ADR-0430-choose-materialized-view-refreshes-from-current-inputs.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Iceberg source selection and nested materialized view refresh"
  - "https://github.com/apache/iceberg/pull/11041/commits/f14fb1451d7fd6303d9083c133687d258d8e16b7"
code-anchors:
  - "novarocks/sql/planner/src/planning/catalog.rs (SqlMvReadChoice)"
  - "novarocks/maintenance/mv/src/execution/refresh_preparation/definition_access.rs (definition_data_checks)"
  - "novarocks/maintenance/mv/src/persistence/publication_facts.rs (check_projection)"
  - "novarocks/connector/iceberg/src/commit/overwrite.rs (prepare_replacement)"
  - "novarocks/connector/api/src/connector/document_storage/keyed.rs (KeyedMvPublicationPath::observe)"
---

## 问题

同一句刷新多次读取一个表，或通过上游物化视图读表时，怎样在重启后确定每次读到了什么、谁有权读、哪些发布仍能使用？

## 背景与执行事实

主分支追加后，固定快照和标签可以继续指向旧行。隐式当前读和显式 main 即使指向同一个快照，也可能分别按当前 schema 和历史 schema 解析同名字段。只看表 UUID 和快照无法区分这些位置。

| 材料 | 持有的事实 | 使用者 |
|---|---|---|
| 公开视图 V | 定义环境、UUID 和版本 | 按名字重开并检查公开身份 |
| 绑定 B | 目标身份、沿途视图版本、每处基表选择和字段身份 | 解释该次发布的读取条件 |
| 私有记录 P | 按 B 顺序的可版本化端点、结果行数与策略来源 | 计算变化窗口、判断复用 |
| 结果表 S 上的 refresh-state | V、刷新起点、去重后的公开来源 | 其他 Iceberg 读者和本地配对检查 |
| 可选聚合状态表 T | 本表已提交的状态和端点 | 独立核验后接续或补发 S |

## 考虑过的选项

- **按上游可服务结果刷新，设计否决。** Trino 484 的上游读取遵守宽限和过期策略，能复用旧值，也可能因上游 FAIL 拒绝。这里要求只刷新下游就能得到指定基表输入，且无需保留上游旧存储。
- **只保存公开集合，设计否决。** Iceberg 草案按集合表达来源。两个不同时间位置交换端点后集合可以完全一样。无法从集合恢复增量窗口的起点，私有顺序记录解决这个歧义。
- **分别写删除和追加快照，设计否决。** 同一提交能原子切换头，但会给外部历史读者留下中间空结果。一次替换快照能同时表达移除、新增及本次记录。

## 裁决

1. **按引用位置选择。** SQL 保留隐式当前、固定 ID、分支、标签或毫秒时间。Connector 从本句同一观察取得选定端点、投影和实际窗口。按需要补齐同版本历史。当前空表没有端点，选定零行快照仍有 ID。算法缺少所需读取能力时按原策略选全量，实际读错保留错误。
2. **按公开定义判依赖。** 下游记录经过的公开版本和展开叶子。相对于每一目标，按最终基表判断跨目录。仅跨过另一目录的公开视图不产生未知。系统表上游列按物化视图的公开身份去重，保留原可见性。
3. **按访问路径授权。** 从执行用户开始。上游自身精确新鲜、映射和子树相符、无策略标记且内部没有命中行过滤或相关掩码时，检查止于上游输出。即使计算增量仍需读叶子，这一授权也成立。先保留掩码匹配事实，再按可读性分析表达式。输出策略照常应用，其余路径逐层检查受托权限。普通查询沿 ADR-0420。
4. **按用途记录策略。** 私有策略来源包括展开视图、叶子和实读的同目录上游存储。分支和标签按原名和类别重开，时间按原时刻重选，数字固定读取沿用与当前 main 比较的规则。分批追加保留旧批次语义。公开集合不含策略专属来源。
5. **每表一次发布。** T 和 S 各自提交，T 在先。全量和重分区在同一快照表达移除与新增。S 成对写入 P 和草案格式的公开记录。沿扫描头跳过所有 replace，包括带副本的整理，碰到第一份非整理就停止。记录单边缺失报损坏，两边都没有不能借用更老发布。版本承接保留原起点和输入。独立核算自动过期及提交结果。
6. **按原发布重开。** 用该 P 自己的 B 核对位置、目标和公开投影。查下游新鲜度无需找上游当年的存储载体。点名查询沿用自身宽限和过期策略，刷新不用上游宽限。

## 接受的妥协（诚实记录）

重复位置增加私有记录和分析成本。公开集合只能验证投影，无法单独证明每个位置的实际扫描。上游过时或受策略影响时可能重算整棵子树。跨目录基表仍可能只有未知新鲜度。两张表分别提交允许 T 领先 S，恢复须独立核验。首次发布前没有旧私有格式迁移路径，需要重建旧对象。

## 何时重新评估

Iceberg 正式格式改变引用、空端点或整理规则时，重新核对公开投影和查找边界。目录能提供跨目录一致的版本观察时，重审未知新鲜度限制。若出现重复展开占据主要规划成本的实测负载，在不合并身份、策略或读取位置的前提下评估共享分析结果。
