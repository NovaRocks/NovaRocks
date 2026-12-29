---
id: ADR-0430
title: "Choose materialized view refreshes from current inputs"
domain: [frontend-mv]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0451
    scope: "Replace current-only reads, recursive storage edges and skip decisions. Keep grace and state continuation."
    link: "ADR-0451-publish-materialized-view-inputs-by-occurrence.md"
partially-supersedes:
  - id: ADR-0219
    scope: "Evaluate lineage per maintenance algorithm. Keep the format rules for writes and duplicate-match checks."
    link: "ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md"
  - id: ADR-0282
    scope: "Rule 2. Disabling incremental refresh requires complete recomputation. Keep conditional publication."
    link: "ADR-0282-materialized-view-mutations-use-lake-evidence.md"
  - id: ADR-0333
    scope: "Rule 2. Forced refresh and independently usable state precede the unchanged-result decision. Keep statement-local verification."
    link: "ADR-0333-verify-materialized-view-refreshes-within-the-statement.md"
  - id: ADR-0290
    scope: "State is optional and can be paused. Keep the order of state and result publication."
    link: "ADR-0290-aggregate-mv-state-precedes-result-publication.md"
  - id: ADR-0294
    scope: "State participation and layout changes within an owned generation. Keep object ownership and exact cleanup."
    link: "ADR-0294-iceberg-materialized-views-bind-public-definitions-to-private-storage.md"
  - id: ADR-0305
    scope: "Omitted grace, dependency freshness and time. Keep paired publication and result counts."
    link: "ADR-0305-iceberg-mv-publication-and-query-freshness.md"
  - id: ADR-0410
    scope: "Separate definition bindings from policy versions and distinguish named reads from rewrites. Keep rebinding and error attribution."
    link: "ADR-0410-evaluate-materialized-view-freshness-and-aggregate-recovery-against-source-bindings.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 refresh selection, policy history and grace"
code-anchors:
  - "novarocks/maintenance/mv/src/refresh_strategy.rs"
  - "novarocks/maintenance/mv/src/freshness.rs"
  - "novarocks/maintenance/mv/src/domain/iceberg_refresh/async_preparation.rs"
  - "novarocks/maintenance/mv/src/domain/view_read.rs"
---

## 问题

一个订单视图已经发布，第一批由只能看到东区的用户刷新。管理员希望补齐西区订单，但源快照没有改变。何时必须重算，何时可以跳过？新订单写入后，点名查询与直接汇总订单各能使用哪一次发布？

## 背景与执行事实

公开视图 V 的定义与结果表 S 分别提交。S 的快照同时记录标准刷新状态和私有发布记录 P。可维护的聚合还可能拥有状态表 T。若 T 已提交而 S 未提交，查询仍只能看到 S。执行用户、当前策略、此前各批次实际使用的来源和 T 的进度可能分别变化。

## 考虑过的选项

- **采用** Trino 484 的点名宽限和按刷新账号应用策略的语义。允许支持的确定性单表查询只追加新批次。以显式关闭增量提供完整重算入口。
- **设计否决** 在检查开关前返回新鲜。管理员无法在输入未变时替换受限结果。同样，沿用一次发布的宽限来判断依赖是否变化，会让任意深度的旧结果掩盖基表变化。
- **成本否决** 为每一行持久化执行用户、策略表达式与字段版本。换用户或修改规则本身不要求追溯改写已有批次。记录影响结果的事实及其可比较的数据版本即可。
- **待评估** 刷新下游时根据上游宽限展开定义。当前以实际使用的上游存储为直接输入，改变路径还会改变授权范围与本次真正读取的来源。

## 裁决

本变更合入后，以下规则同时适用于计划解释和执行。刷新由同一语句完成身份检查、输入固定、计算、核验与条件发布。

1. 可持久化且输出可写的查询可以完整计算。定义经展开读取的普通 Iceberg 基表支持 v2、v3 的隐式当前读。只在选定算法需要时检查行谱系。保留优化前的全部定义来源。常量查询可以没有来源。无快照按空关系计算，首次产生快照后完整重算。空结果也要准确发布。
2. 关闭增量时直接按本次输入重算。仍须验证当前授权、目标归属和发布契约，无须访问仅供历史比较的策略表。普通刷新优先判断可用的领先 T，再考虑跳过、只发布进度或按变化窗口计算。完整且未受策略影响的 T 有独立起点，输入继续前进时可从它维护。跳过不会续期。读取、执行与撤回核验错误沿原路径失败。
3. 展开后确定性单表扫描、过滤和投影可使用已证明的追加，包括其间只整理文件的窗口。起点正文过期时仍需证实祖先关系和新增内容。历史不足时用可读的当前输入完整计算。追加保留旧批次的标记和策略依赖，全量重新建立。定义按绑定判断，策略表按对象与数据版本判断。同一表兼任两者时分别核对。普通刷新完整检查可比较的历史策略来源。过去跨目录的不可比项直接贡献未知。
4. 可维护的聚合在需要时先提交 T 再提交 S。暂停时 P 不引用 T，原 T 仍按归属管理。恢复或变更布局时核实作者、绑定、代际和实际端点。不可沿用的状态须重建。保留原对象条件提交、未知结果核实、按实际引用维护及准确清理。
5. 点名默认无限宽限，显式零要求精确新鲜。显式正宽限按发布对应的刷新开始时间和读语句开始时间比较，包含截止点。版本变化先核实绑定和历史。透明改写缺省或零均要求精确新鲜，正宽限只允许可证的纯数据前进。受策略影响的发布不能用于改写。
6. 系统表按投影核验宽限前的状态。直接上游换存储快照即过时，也要递归核对其输入。已知过时优先于未知。合并定义和策略的最早可证变化时间。不可确定时取本次发布的刷新开始时间，仍新鲜、没有发布或可证从未新鲜时留空。下游直接输入未变仍可跳过刷新。

## 接受的妥协（诚实记录）

管理员普通追加可能只写入新西区订单，历史缺行要显式重算。默认点名可能长期看到旧数据。跨目录、系统关系、元数据表或非确定输入可使普通刷新反复全量执行。存储表与状态表之间仍可能发生部分提交。私有记录切换要求按旧版流程删除旧对象后重建。

## 何时重新评估

引入显式版本来源、按上游策略展开下游刷新或新的维护算法时，重新检查实际输入和授权。若产品要求修改策略即撤销旧批次可见性，再评估历史标记粒度、重算成本及撤权时序。
