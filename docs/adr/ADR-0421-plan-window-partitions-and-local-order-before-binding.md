---
id: ADR-0421
title: "Plan window partitions and local order before binding"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0236
    scope: "Rule 2 permits a per-partition counter for a standalone unordered row_number. Keep exact ranking eligibility in rule 3."
    link: "ADR-0236-installed-optimization-domains-and-partition-rank-retention.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 ORD-3 partitioned lane execution"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/derive/window.rs (partition_distribution)"
  - "novarocks/sql/planner/src/planner/physical/local_window.rs (plan_local_windows)"
  - "novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs (lower_window_input)"
  - "novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs (check_window_stream)"
  - "novarocks/execution/kernel/src/exec/operators/row_number.rs (RowNumberOperatorFactory)"
---

## 问题

同一分区中的行到达同一 Task 后，哪些输入能直接交给窗口？怎样复用已有顺序，又让多个 Driver 分担不同分区？

## 背景与执行事实

远端按租户分发，能够让每个租户的每个账户都在一个 Task 上。该 Task 内，多个 Driver 可以从同一接收端取不同的页。若每个 Driver 直接给账户编号，同一账户可能有多个首行。反过来，按账户和租户分发也不能保证同一租户的所有账户在同一处。

## 考虑过的选项

让每个 Task 始终先汇合再排序很简单，但热点以外的分区也会串行。由 BE 绑定时决定是否重新排序，则 FE 无法预先分清吸收全部输入的边和传播背压的边。选择在 FE 先区分实际宽度类别，明确每次交换和排序。

## 裁决

1. 窗口只要求远端共置。单实例或已有分布键为有效分区键的非空子集时可以沿用。Join 和精确哈希的匹配要求保持原样。远端交换会丢失发送端的本地布局和顺序。FE 在解析 DOP 后、求解等待图前选择单路或多路，只收窄相关 Task 的合法宽度。远端分区数和单写者的约束各自保留。
2. 完整分区键 P 用于分区判等。去掉常量、UNKNOWN 和相同引用的重复项得到有效分布键 E，原表达式仍按既有规则求值。多路执行沿用非空且包含于 E 的本地哈希键 H，缺失时优先选择连续窗口组共享的键。E 为空时汇到单路。单生产者按队列保序，多生产者混合后清除顺序。各队列分别通知读者，共用写入水位，终止唤醒所有相关等待者。
3. 普通窗口可以继承 P 的实际排列、方向和 NULL 位置。完整 P 连续之后必须按组内键 O 的真实顺序读取。同伴只比较原 O。已有前缀完整则直读，部分匹配时只补排等前缀段，缺失时完整排序。可以用较长的 O 服务短组。增量排序跨段合页，有限需求下可先交付闭合段。完整排序和精确排名读尽输入，截断向上的早交提示。外层全局排序仍要求实例单流。
4. 仅调整 [ADR-0236](ADR-0236-installed-optimization-domains-and-partition-rank-retention.md) 第 2 条。裁剪后只剩一个无序 row_number 且 E 非空时，按完整 P 保存各自的 BIGINT 计数。允许在安全的相邻过滤条件下保留正上限 K，仍执行原过滤。不能越过另一个窗口、必需错误或易变求值。带顺序的排名仍遵守第 3 条的精确签名和 [增量候选规则](ADR-0420-merge-stable-segments-and-gather-ordered-pages.md)。
5. 每条 lane 独立推进帧、同伴和待发页。沿用[流式窗口](ADR-0415-advance-windows-by-row-and-frame-readiness.md)的错误、撤回和交付顺序。已经锁存的本地失败沿原路径报告。普通 EXPLAIN 列计划事实，ANALYZE 按原 Task、节点及算子合并真实输入行数。空实例计零，缺失与截断不能当零。均值和总体相对标准差取全体实例，零均值不报告百分比。

## 接受的妥协（诚实记录）

同一热点分区始终由一个 Driver 处理。多个窗口组的公共键选择是局部决策，可能牺牲均衡。行号依赖未指定的到达顺序时只承诺每个分区从一开始连续编号。按分区保留的状态进入原查询内存账，不引入溢写或跨 lane 同步。

## 何时重新评估

若有序远端合并可直接提供连续分区，或真实负载显示公共键选择造成显著倾斜，再评估交换协议和代价搜索。若增加按分区溢写，需同时复核等待图、错误交付和重放。
