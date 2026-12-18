---
id: ADR-0349
title: "Order collection inputs and map probes before lambda requests"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-18
provenance:
  - "discussion: 2026-12-18 strict collection inputs and observable Trino map probes"
code-anchors:
  - "novarocks/sql/planner/src/binding.rs (strict_null_argument)"
  - "novarocks/scalar/functions/src/authoring/collection_lambda.rs (CollectionLambdaSignature)"
  - "novarocks/scalar/collection-functions/src/collection_lambda/kernel/paired.rs (Paired)"
  - "novarocks/scalar/value-arrays/src/hash_eq/key/probe.rs (trino_map_slot)"
---

## 问题

高阶集合函数怎样决定一行中还须计算哪些普通实参、比较哪些键、调用哪些函数体，才能保留可见的第一个错误？

## 背景与执行事实

[ADR-0272](ADR-0272-collection-lambdas-use-bound-body-requests.md) 规定回调的原位置、参数和捕获。
[ADR-0281](ADR-0281-argument-demand-preserves-sql-errors.md) 规定严格实参和按需停止。
双集合调用的两列可来自不同的行子集，集合内的元素又有独立偏移。

| 阶段 | 决定下一步的事实 |
| --- | --- |
| FE 定型与简化 | 已选重载的普通集合位置和已知 NULL。类型与函数体先完成分析。 |
| 逐行求值 | 左列成功且非 NULL 的行才需要右列。空集合仍需右列。 |
| 输出配对 | 数组按最长输入补齐。MAP 先按左序查右键并调用，再按右序调用未命中项。缺位与值为 NULL 都可传入回调。 |
| 复合键相等 | 字段 UNKNOWN 可以被另一个字段的 FALSE 覆盖。查找时若整个候选键的比较为 UNKNOWN，本行立即失败。 |

Trino 484 的 `MapHashTables.computePosition` 和 `SqlMap.seekKey` 使候选访问顺序可观察。
例如右表仅有键 `ARRAY[NULL]`，元素为 INTEGER。查找 `ARRAY[1]` 从空槽开始，查找 `ARRAY[2]` 则访问该键，产生不确定比较。
[集合键身份](ADR-0347-use-typed-collection-keys-and-host-admission.md) 仍用于构造和去重。

## 考虑过的选项

- **先算所有输入，统一筛选（设计否决）**。索引简单，却会暴露本应跳过的右式错误。先完成所有键查找还可能让后继键错误覆盖更早的回调错误。
- **用构造索引筛查候选（设计否决）**。可以复用完整哈希过滤和 IDENTICAL，却会跳过会产生 UNKNOWN 的碰撞，改变查询结果。
- **沿原位置推进每行（采用）**。固定普通实参和单个回调，按实际行域发出请求。只在会影响结果的查找中使用 484 的候选顺序。

## 裁决

1. **严格位置**。单体高阶声明中，体位置之前的普通集合均严格。FE 在任一严格位置已知 NULL 时产生原类型的 NULL。运行时未知的列按原序收窄，各列分别按自己的行映射读取。回调位置与补入的元素不参与这项简化。
2. **键与探测**。共同键类型选取 HASH_CODE，没有专用算子的类型使用对应的 XX_HASH_64。非空右表按原序插入两倍条目数的槽位，按 484 将哈希高低半部异或后无符号缩放。线性探测遇尾回绕，逐槽以右侧候选为等号左操作数，遇空才判缺失。嵌套 MAP 的内部查找使用相同规则。
3. **回调与错误**。每个左键查找成功或确认缺失后才发出回调。以原位置标记命中，即使值为 NULL 也只调用一次。失败时撤回同一父行的部分结果，控制失败仍沿原宿主传播。

## 接受的妥协（诚实记录）

每行右表占用与条目数成正比的临时空间，碰撞链可能很长。逐键请求也增加调度开销。这样保留了回调和查找之间的顺序，且不需要预先求值后再丢弃失败。两倍槽数来自 484 的可观察算法，内存仍由原宿主准入。查找、构造和聚合各自确定根哈希操作，共享语义相同的值操作。

## 何时重新评估

- 新重载含可空状态或多个回调时，扩展位置声明并同步核对 FE、冻结验证和运行时需求。
- Trino 更改 HASH_CODE、嵌套键比较或槽位算法时，用空槽、碰撞与首错样本复核新基线。
- 实测合并耗时集中在逐键回调时，评估跨独立父行组批，保留每行的查找与回调顺序。
