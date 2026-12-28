---
id: ADR-0428
title: "Count distinct values in retained window frames"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related:
  - "ADR-0287-native-variant-value-and-relation-contract.md"
  - "ADR-0364-preserve-grouping-before-pruning-aggregate-order.md"
  - "ADR-0427-advance-windows-by-row-and-frame-readiness.md"
date: 2026-12-27
provenance:
  - "Trino 484, e2d50bb733e193607c44be84ad80ce2430ba1d01, TestWindow and single-node count probes"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (resolve_aggregate_function_call_with_order)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_distinct_key.rs (Bound::append)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_distinct.rs (Distinct::update)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_count_window/distinct.rs (Pending::schedule, Cursor::advance_frame)"
---

## 问题

如何在滚动窗口里精确计算去重人数，同时保留每条明细、原始分区、空帧与排除语义？

## 背景与执行事实

按顺序访问 A、B、A、C，最近三行的去重人数依次是 1、2、2、3。第四行移出第一次访问的 A，窗口里还有一次 A。若只存是否出现，删除 A 后会错误地返回 2。把这四行先按用户去重也会破坏帧的行号。

Trino 484 的 `count(DISTINCT x ORDER BY i) OVER ()` 在两行 (i,x) 为 (1,7)、(2,7) 时均为 1。排序键 i 仍要通过名称和类型分析。去掉 OVER 后，同一表达式违反普通 DISTINCT 聚合的排序成员规则。

## 考虑过的选项

- 两个前缀的去重人数相减会漏掉跨越起点的重复用户，无法得到精确计数。
- 逐帧重建易于处理回退与排除，但在固定宽度滑动时会反复读取重叠区。
- 可删除的次数表需要保存仍有贡献的键，能只处理连续帧之间新进入和离开的行。

## 裁决

1. 按公开重载确定参数，分析调用内排序，按所选类型检查可比较性。保留分组和权限依赖，裁去两个计数不需要的调用内排序。窗口的排序仍决定帧和同伴。
2. 由窗口的 Single 准备入口接收原聚合契约。普通聚合的阶段、编码和实现选择保持原状。分区沿原交换路径到达同一个窗口执行方。每个调用持有自己的状态。
3. 聚合指定输入位置和 NULL 资格。按已投影的类型写入自定界键，散列相同还要比较完整内容。自有键与次数表使用查询分配器。COUNT 跳过顶层 SQL NULL。含不可匹配值的 VARIANT 每次单独贡献，按原位置撤回。COUNT_IF 只保存 TRUE 出现次数。
4. 相同连续帧复用结果，前缀只处理追加部分。连续帧两端单调前进时先撤回旧帧独有的行再加入新帧独有的行，跳过中间空隙。出现实际排除、回退或清空时退掉旧状态，按最终保留段重建。撤回只属于可精确更新的计数。
5. 让出工作时保留清理进度和下一行位置，恢复后重借输入。完整帧提交后才交出 BIGINT 和历史需求。按 ADR-0427 保留可回访的列，前缀无需为键保留原页。失败沿原控制路径退出，释放本分区状态。

## 接受的妥协（诚实记录）

高基数前缀的内存随不同值数增长。实际排除或动态回退可能需要逐帧扫描保留段和释放旧键。不能以近似计数替代内存不足的失败。对于只按 x 分组却在窗口调用内以未分组的 i 排序的例子，484 会触发内部异常。这里保留分析期分组错误。

## 何时重新评估

当出现实际排除的宽帧热点，或键容量成为查询的主要内存消耗时，依据位置访问、键容量与峰值保留记录重新评估增量维护和存储方式。
