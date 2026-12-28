---
id: ADR-0436
title: "Settle ALL set operations on the left rows"
domain: [pipeline-execution, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0243]
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-11 INTERSECT ALL and EXCEPT ALL"
code-anchors:
  - "novarocks/execution/kernel/src/exec/operators/setop/staged/tail.rs (output_rows)"
  - "novarocks/execution/kernel/src/exec/operators/setop/staged/artifact.rs (Artifact, LeftPages)"
  - "novarocks/execution/kernel/src/exec/shared_stage/key_bitmap.rs (increment, take_one)"
  - "novarocks/execution/physical-plan/src/plan.rs (SetOperationKind)"
---

## 问题

`INTERSECT ALL` 和 `EXCEPT ALL` 按每个键的重复次数决定返回几行。次数由谁统计，返回的行从哪里来？

## 背景与执行事实

左侧有 3 个 7，右侧有 2 个 7。`INTERSECT ALL` 返回 2 行，`EXCEPT ALL` 返回 1 行。

相等的行不一定相同。`0.0` 与 `-0.0` 相等，同一时刻的两个时区写法也相等。Trino 484 把所有输入合在一起，用 `row_number` 编号再按次数过滤。每行保留自己的写法，留下的行可能来自任一侧。

去重的集合运算只需要每个键的一份代表值。[ADR-0243](ADR-0243-set-operation-shared-stages-and-exactly-once-placement.md) 的索引构建完成后就释放左侧输入，每个键只留一位是否命中。

## 考虑过的选项

- **改写成 UNION ALL、窗口编号和过滤，成本否决。** 这是 Trino 的做法。它要对所有输入一起分区排序，大的右侧也要全部留存。
- **只存每个键的次数，把代表值重复输出，语义否决。** 相等但写法不同的行会变成同一个写法。
- **沿用共享阶段，保留左侧的行，按输入计数，采用。**

## 裁决

1. **量词属于运算本身。** 从分析到执行，`INTERSECT ALL`、`EXCEPT ALL` 与去重形式是不同的运算。混合的链式写法保持 SQL 的结合次序，不合并。全部列都参与比较，外层不读的列也不裁剪。
2. **左侧的行留到输出。** 采集时同时保留左侧各页和每行所属的键。右侧仍只探测，不留存。
3. **探测阶段每命中一行计数加一。** `INTERSECT ALL` 的每个右侧输入各有一组计数，`EXCEPT ALL` 的所有右侧输入共用一组。计数为 64 位，每个键占一个字。
4. **输出阶段逐行结算。** 左侧的一行从计数中取走一个。`INTERSECT ALL` 从每组都取到才返回，`EXCEPT ALL` 取不到才返回。每行只结算一次，因此并行的输出者不需要协调，也不需要左侧次数。
5. **返回哪几行不作保证。** 只返回一部分相等行时，由并行次序决定选中哪几行，但都来自左侧。Trino 不保证来自哪一侧，两边因此可能返回写法不同的相等值。

ADR-0243 第 2 条对 ALL 的拒绝取消。去重形式的阶段、等待关系、行放置和退出规则不变，ALL 沿用同一套规则。

## 接受的妥协（诚实记录）

左侧的行要一直留到输出完成，占用大于去重形式，右侧很小时也是如此。`EXCEPT ALL` 不能交换两侧，`INTERSECT ALL` 交换后会返回右侧的写法，所以左侧固定为构建侧。

## 何时重新评估

- 若左侧的留存成为实际瓶颈，考虑让采集页支持溢出或分批结算。
