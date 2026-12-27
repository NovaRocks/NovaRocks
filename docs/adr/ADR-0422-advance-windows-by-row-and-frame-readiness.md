---
id: ADR-0422
title: "Advance windows by row and frame readiness"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0274
    scope: "Rule 2 only. Project arguments before the group and evaluate ready rows in physical call order, including BY."
    link: "ADR-0274-window-setup-precedes-tracked-batch-output.md"
  - id: ADR-0401
    scope: "Rule 4 only. Allow selected exact sums to update across actual frame exclusions."
    link: "ADR-0401-evaluate-typed-window-frame-inputs-once.md"
  - id: ADR-0406
    scope: "Rule 6 only. Allow selected exact sums to update across actual frame exclusions."
    link: "ADR-0406-share-typed-ordering-and-preserve-window-frames.md"
  - id: ADR-0417
    scope: "Numeric histogram rule 2 only. Capture each result during row advancement and keep its in-place compaction for the next frame."
    link: "ADR-0417-preserve-numeric-histogram-compaction-across-window-frames.md"
related:
  - "ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md"
  - "ADR-0370-batch-operator-output-under-finite-demand.md"
  - "ADR-0376-bind-aggregate-callbacks-by-logical-position.md"
  - "ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md"
  - "ADR-0403-preserve-qdigest-input-domains-and-snapshot-time-dependent-window-results.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27, window groups, frame readiness and per-column history"
  - "reference: Trino 484 QueryPlanner, RegularWindowPartition and AggregateWindowFunction"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/window_inputs.rs (prepare)"
  - "novarocks/scalar/functions/src/window_stream.rs (WindowAccess, WindowWork, WindowInputView)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_window/lane.rs (Lane::advance)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_window/history.rs (RowStore::release)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_window_batch.rs (WindowBatchCursor)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_adapter/stream.rs"
---

## 问题

给已排序输入逐行计算窗口时，什么时候可以交出第一行，哪些错误必须已经发生？为下一行保留哪些列，是否需要重新更新状态或重新取得结果？

## 背景与执行事实

同一分区按键 10、10、11 到达，金额分别为 3、5、2。按 ROWS 累加，第一行就可以给出 3。按默认 RANGE 累加，看到 11 才能确定前两个金额之和为 8。若同组还取后两行的金额，看到 11 时也只能交出第一行的两个结果 8 和 2。第二行的累计值仍是 8，前瞻值需要第四行或分区结束才能确定。

输入批、同伴组、分区、工作页与交付页有各自的边界。Arrow 允许合法输入在多段中分别保存，拼成一列或重复展开后可能超过某一层 32 位偏移的范围。一个已经交出的子数组还可能直接引用输入。

## 考虑过的选项

- 整次调用先建立所有结果，再按页取值。设计否决。它使同一节点内较早调用的后行错误越过本行尚未推进的调用，也会对多个本可单独表示的页施加整列偏移限制。
- 每个分区全部到齐后逐行执行。Trino 484 的普通窗口分区按行、按函数处理，聚合可以延续状态。对动态偏移等调用采用完整分区。对仅需有限前瞻或同伴闭合的调用，整分区等待会连同宽透传列一起延长保管时间，且阻止有限需求提前完成。这部分等待按成本否决。
- 共享投影列，按本组最晚的就绪条件推进，每个调用独立说明历史需求、状态和结果的有效期。采用此方案。

## 裁决

1. 先按需求裁剪调用。为每个仍有调用的窗口组准备普通实参、调用内保留的排序值和帧输入，在该组需要的交换或排序之前生成。真实常量保留常量池和序号。命名帧同一来源的同一端点共享求值，不合并两个独立的易变表达式。完整处理起点的原值、校验、转换和边界计算，再处理终点。已执行的上游错误沿原路径失败。
2. 一个分区只由当前执行通道推进。分别合并固定前瞻的最大距离、同伴闭合和分区闭合要求。后继分区首行只比较一次，原尾部排尽后再接管这行。每一行按物理调用顺序执行，包括 BY。首错后不再推进后续调用或后行。函数域的检查只在实际到达该行时发生。ADR-0274 的重载、修饰词、两源选值、单值布局与计量约束继续适用。
3. 帧保留原边界与排除后的成员。历史按输入列合并剩余区间和仍被选中的位置，已交付前缀只保留仍需的值及位置。移动帧按重载能力撤回或按原顺序重建。普通精确 SUM 允许对实际排除的成员增减。COUNT 仍可使用前缀差。无此能力的调用在实际排除影响成员时按原序重建。
4. 状态延续与结果复用分别判断。重复帧可不更新状态。终结会改变状态时，每个输出行均须终结，下一行从变更后的状态继续。例如 `numeric_histogram` 每次输出都原地压缩，帧边界相同也要重新取值。按行保存当前输出，替代数值直方图版 ADR-0417 第 2 条的整分区快照布局。已经产生的独立快照在测量和恢复时不再读钟或重做回调。回调体按物理调用保管。失败同时保留本行、原帧、贡献位置和实际表达式错误，单行参数批内位置不能代替输入位置。
5. 共享原 driver 工作页。长扫描、成员更新和稳定归并记录下一步位置，用完余额时可在一行中间让出。无需新输入即可推进的状态继续运行。展开前按每次实际引用核对嵌套偏移和行字节，合法宽行可独占一页。成块后沿用 ADR-0370 的追加、半页移交及封页规则。两步对字节软目标的判断时刻不同。
6. 先续交已得结果。每步至多交出一页，有限需求可及时取得短页。提示不跨远端 Exchange，远端仍可撤回。保留撤回前已发生的失败。正常退出、取消、失败和短读沿用原算子退出路径，未交状态随算子释放，已交别名携带来源至最后引用释放。

## 接受的妥协（诚实记录）

同组最慢的调用会推迟其他调用。动态偏移、大同伴组、无界后继和需要历史回查的调用仍可能保管整个分区或其中若干列。没有精确撤回能力的移动帧可能反复重建。工作页限制位置访问，不能把一次合法单值构造拆成任意小的工作量。上游阻塞排序及远端取消传播仍会影响客户端观察到的首行和失败。

## 何时重新评估

当大分区的真实查询归属显示完整分区保管成为主要限制，或重建代价主导已观察的工作量时，分别评估外存分段、按能力拆组和新的可撤回重载。若改变组边界或投影顺序，须重验易变表达式、首错和有限需求的可见结果。
