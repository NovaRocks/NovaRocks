---
id: ADR-0437
title: "Start empty groups in the stage that reads rows"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-13 combined grouping elements and empty input"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/grouping_sets.rs"
  - "novarocks/sql/planner/src/analyzer/mod.rs (GROUPING_SET_ORDINAL)"
  - "novarocks/sql/planner/src/planner/logical/build/aggregate.rs"
  - "novarocks/execution/physical-plan/src/validation/node.rs (validate_empty_groups)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_aggregate.rs"
---

## 问题

`GROUP BY GROUPING SETS ((id), (), ())` 的两个空集合各要返回一行，没有输入时也一样。聚合分多个阶段、在多个 Task 上运行时，由谁产出这两行，又怎样保证各只有一行？

## 背景与执行事实

分组集合由 Repeat 复制输入行，未参与的键写成 NULL，再交给普通的哈希聚合。哈希聚合只为见过的键建组，没有输入就没有行。没有键的全局聚合另有自己的空输入规则。

重复的集合要各自成组。`grouping()` 的位掩码无法区分两个相同的集合，也无法区分真实的 NULL 键与补出来的 NULL。

Trino 484 给每个集合编号，局部聚合为空的全局集合输出中性状态，最终阶段按编号合并。

## 考虑过的选项

- **最终阶段补行，设计否决。** 最终阶段按键分布在多个 Task 上。每个 Task 都要知道自己是否负责某个空组，还要等确认没有上游状态才能补。
- **计划外另接一个常量分支再合并，成本否决。** 每个空集合多一条 UNION 分支和一次全局聚合，输入要读多遍或另行共享。
- **读原始行的阶段预先建组，采用。** 每个 Task 都输出空组的中性状态，它们经过与普通组相同的分布和合并。

## 裁决

1. **集合编号是隐藏的分组键。** 展开多个分组集合时，Repeat 总是写出从零开始的编号，聚合把它与原分组键一起分组。编号不进入用户可见的列。
2. **空组由计划列出。** 聚合节点的 `empty_groups` 为每个空集合给出全部键的取值，即 NULL 或 Repeat 写入的 Int64 常量。执行端不从表达式或集合形状推断。
3. **读原始行的阶段建组。** 它启动时就建好这些组，键相同的行加入同一组。之后的阶段只合并状态，不能再列出空组。
4. **一步完成的聚合必须单点输入。** 否则每个实例都会输出一行。物理计划校验在冻结时拒绝这种计划，也拒绝值的个数或类型与键不符的空组。
5. **带 DISTINCT 调用时不拆分。** 局部去重会把去重参数加进键，空组就没有唯一的键。这种聚合只用一个阶段。

## 接受的妥协（诚实记录）

- 有空集合又有 DISTINCT 调用的聚合在一个 Task 上完成，不能利用多个 BE。
- 每个局部实例都为每个空集合发送一行中性状态，即使它读到了行。

## 何时重新评估

- 若含 DISTINCT 的小计成为实测瓶颈，比较先按去重参数分组、再单独补空组的计划。
