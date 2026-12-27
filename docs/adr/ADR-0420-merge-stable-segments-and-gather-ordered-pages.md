---
id: ADR-0420
title: "Merge stable segments and gather ordered pages"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0236
    scope: "Replace repeated ranking after a full sort with one incremental retention author. Keep rank semantics and optimizer eligibility."
    link: "ADR-0236-installed-optimization-domains-and-partition-rank-retention.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 segmented local sort, incremental candidates and paged merge"
code-anchors:
  - "novarocks/execution/kernel/src/exec/operators/compiled_sort.rs (SortOperator)"
  - "novarocks/execution/kernel/src/exec/operators/sort/segment.rs (Encoder, Pass)"
  - "novarocks/execution/kernel/src/exec/operators/sort/candidates.rs (Candidates)"
  - "novarocks/execution/kernel/src/exec/operators/sort/cursor.rs (SortedCursor)"
  - "novarocks/execution/kernel/src/exec/ordered_merge.rs (OrderedMerge)"
  - "novarocks/execution/kernel/src/exec/operators/row_gather.rs (PageGather)"
---

## 问题

本地排序和排名怎样在可暂停的执行中保持同键行的顺序，在下游只收取部分结果时正确恢复，同时让窗口看到确定的页界？

## 背景与执行事实

排序读入已求值的列。ADR-0406 规定类型、方向、NULL 位置和同伴关系。把分区前缀记为 P，把组内排序键记为 O。稳定次序只在 P、O 都相等时起作用。跨来源没有由 SQL 额外指定的全局到达顺序。

| 持有者 | 保留什么 | 何时移交或释放 |
|---|---|---|
| 单个排序实例 | 原批、已写字段、在途增长和段内排列，或每个 P 的候选 | 输入结束时将有效存储移给游标 |
| 有序游标 | 排序内存上下文、来源和未确认位置 | 每段读尽即撤销该段持有，候选按读取次序移出 |
| 归并核 | 已冻结的来源次序、来源头位置、比较进度、待确认区间和可选余量 | 只确认调用者实际收取或跳过的前缀 |
| 取列件 | 本页的来源引用、行地址、列字节和各层偏移 | 一次组装一页，交付后的共享存储由实际别名持有 |

例如两个有序来源分别为 `[1,2,5]` 和 `[4]`。第一个连续胜出区间为 `[1,2]`。若当页只装下 1，下次先读 2，再取 4。若 1 也装不下，交付已有页后从 1 继续。工作额度用尽时保存半页。窗口可能在不同输入页关闭不同分区，因此任意提前封页会改变后继行出错前可交付的前缀。

## 考虑过的选项

- **全量拼接后一次排列和取回，成本否决。** 复用单次 Arrow 排序很直接，但需要同时持有全量原批、拼接列、排列和取回结果。普通 TopN 反复整理已保留行也会重复工作。
- **先推进来源，再尝试组页，设计否决。** 来源可在确认后立即换批。遇到窄偏移溢出时已无法可靠取回未交付行。DataFusion 在保管输入时可缩短前缀。这里把同样的边界判断放在确认前，保留来源释放的自由。
- **段内稳定排列、按地址归并和增量候选，采用。** 沿用 Trino 的按排名保管同伴和 DataFusion 的原批加行号取列思路。沿 Task 的既有输出策略分段和组页，窄偏移上限来自 Arrow 物理表示。
- **跨执行实例归并与外排，待评估。** 两者还需要独立的来源就绪、取消、资源和生命周期安排。

## 裁决

1. **语义键与到达序分离。** 每行按字段写入一次 P 和 O。封段只计键、地址和排列。段内相等取左，跨段相等按段序。段内和多路比较都能从长公共前缀的字节位置继续。同伴只看语义键。
2. **排名只在输入期决定。** 普通 TopN 保留本阶段受检的 OFFSET 加 LIMIT，输出时跳过一次 OFFSET。ROW_NUMBER 的最大堆保留最早的合格行。RANK 按末组之前的行数、DENSE_RANK 按组数决定整组淘汰。无 O 时全分区为同伴。保留数为零也完成已接输入的求值。原批初次整理胜者，之后仅在存活数低于上次整理的一半时重新收集，空批立即释放。过期键可以回收，存活键随候选移交。此规则更新 ADR-0236 中先全排再裁剪的实现选择，保留它的排名定义、唯一作者及优化前提。
3. **确认前保管。** 完整键声明一致才能归并。缺头不能越过，已达余量直接结束。等待、唤醒、是否提前交付短页和传输信用由调用者决定。本地只读已封段。算子按原 driver 交付，时间片不决定页界，已观察的失败不因随后撤回而消失。
4. **按物理列确定页界。** 对齐实际载体后逐行试算，计入 NULL 掩码下实际复制的区间和各层窄偏移。合法超宽首行可以独占一页，单行不可表示沿原布局错误退出。连续范围复用切片，只联合整理需要处理的视图。交错行按列复制。Join 保有自己的配对、外连接 NULL 和前缀规则。
5. **内存随持有者。** 原输入保持原归属。排序在实例子上下文内分配，按 ADR-0337、ADR-0367 登记可预见的扩容。停放时保留同一余额和业务位置，醒后复查。构造失败不发布半成品。退出释放未交状态，已交出的别名保留实际寿命。

## 接受的妥协（诚实记录）

全排仍须容纳所有原批和键，分段只减小单次构造范围。RANK 与 DENSE_RANK 的边界同伴可远大于 K。候选的半满规则摊薄反复整理成本，也可能让少数大值留到下一次整理。单次字段写入、容器调整和已封页构造可同步完成，工作额度不提供实时延迟保证。窗口对同次关闭的分区共同求值，页界改变可能改变错误前可见的前缀。

## 何时重新评估

- 若同口径测量显示小输入的地址维护或多段比较占主导，再评估单段选行和比较批量化的成本。
- 若原批存量或同伴组成为查询越限的主因，结合真实键宽、负载和重写峰值评估外排或不同压紧策略。
- 接入跨执行实例来源时，明确来源唤醒、提前交付、撤回与最后引用的归属。改变窗口合批策略前复验短读、正常早停及后继错误的可见性。
