---
id: ADR-0371
title: "Bind runtime filters on fragment endpoints"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0391
    scope: "Rule 1 coverage and progress checks, and the reduction, lifecycle and equality witnesses in rule 3. Central numbering, local endpoints and independent local validation remain active."
    link: "ADR-0391-derive-runtime-filter-completion-from-join-distribution.md"
  - id: ADR-0481
    scope: "Rule 3 where a local endpoint states how its consumer waits."
    link: "ADR-0481-wait-for-runtime-filters-once-before-the-first-split.md"
partially-supersedes:
  - id: ADR-0353
    scope: "Rule 4 only for runtime-filter cuts. The FE checks cross-fragment relationships and each package carries only local endpoints, binding IDs and local witnesses. Independent local validation, ordered export and the other construction rules remain active."
    link: "ADR-0353-check-rewrite-semantics-at-plan-construction.md"
date: 2026-12-22
provenance:
  - "discussion: 2026-12-22 运行时过滤器跨片段关系与包内编号"
code-anchors:
  - "novarocks/execution/physical-plan/src/validation/runtime_filter.rs (validate_runtime_filters)"
  - "novarocks/execution/physical-plan/src/runtime_filter_binding.rs (RuntimeFilterBindingIndex::derive)"
  - "novarocks/execution/physical-plan/src/plan.rs (FragmentRuntimeFilter)"
  - "novarocks/execution/physical-plan/src/validation/cuts.rs (validate_fragment_runtime_filter_cuts)"
  - "novarocks/server/coordinator/src/query_execution/physical_encoding.rs (completed_plan_scan_facts)"
  - "novarocks/execution/local-compiler/src/runtime_filter.rs (plan_runtime_filters)"
  - "novarocks/execution/worker/src/worker_task_execution/execution_host.rs (prepare_compiled_receiver)"
---

## 问题

一个连接在本片段构造过滤器，另一个片段用它过滤扫描。扫描所在的 BE 需要知道远端连接和其他扫描的哪些事实？

## 背景与执行事实

FE 在完整物理计划上选择过滤位置，能同时看到连接键、生产端、消费端和两侧的交换流。
BE 单独收到一个片段包。它需要把消费端绑定到真实扫描列，按部署授权订阅这个端点。
同一通道可以有多个消费端。过滤器 ID 标识通道，绑定编号标识其中一个端点，二者不能互换。

一个过滤器涉及 F 个片段、E 个端点。若每个包都放入完整描述，端点出现 F × E 次。
即使逐个编码，最终包仍保留这些副本。远端连接的完整见证不能帮助本地扫描确定列。

## 考虑过的选项

- **成本否决**。每个包重复携带整份过滤器并检查跨片段关系。代价随端点数和片段数相乘，检查时仍缺少远端算子。
- **设计否决**。BE 按本片段的端点顺序自行编号。片段可能只看到全局编号的一小部分，多个片段会把不同端点绑定到同一编号。
- **设计否决**。只凭包中的编号打开会话。部署与包分别送达，遗漏某个需要完成的生产端可能使通道一直等待。
- **采用**。FE 统一编号、按片段投影。BE 核对本地事实，并按 Task 核对独立部署。

## 裁决

1. FE 的 `validate_runtime_filters` 检查种类、比较域、端点组合、见证对应、覆盖和生产进展。
   指定范围与内容需求的相邻流只在原计划上检查。部署继续传递通道策略和覆盖条件。
2. 冻结时按所属片段归组，按片段 ID、过滤器挂接顺序、先生产后消费及端点原序分配非零 `u32` 编号。
   导出、扫描和部署共用同一次推导。未知过滤器、编号耗尽或编译中止都不能交出前缀。
3. 每份 `FragmentRuntimeFilter` 携带通道 ID、比较域、生命周期、归约方式、本地端点和本地等值见证。
   编号随端点发送，远端见证只留引用。每个包独立检查编号非零且唯一、本地节点、列、类型、比较域、
   见证与应用位置。动态过滤器与消费列的对应只在包级检查。编号允许跳号。
4. 本地编译直接读取编号。Worker 在当前扫描约束列值的消费端中，按过滤器 ID 查找唯一绑定。
   打开会话前，按 Task 比对程序要求与部署集合。指定范围的扫描消费端由 FE 处理，两侧集合都排除它。
   取不到所需会话就地失败。其余生成与独立片段规则沿用 [原裁决](ADR-0353-check-rewrite-semantics-at-plan-construction.md)。

## 接受的妥协（诚实记录）

单个包不能证明远端见证指向正确的生产端。跨端回归要覆盖 FE 的原计划拒绝和多个片段合起来的结果。
FE 在冻结期间保留端点索引和原序号。通道头仍在各相关片段重复，部署也保有独立的通道事实。

## 何时重新评估

若 BE 开始独立选择跨片段过滤位置，或独立的计划作者需要在缺少 FE 的条件下证明远端来源，
重新评估共享描述和跨片段检查的必要性。届时比较实际传输量、留存和可检出的错误。
