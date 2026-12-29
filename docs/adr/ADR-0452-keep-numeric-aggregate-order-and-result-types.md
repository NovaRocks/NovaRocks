---
id: ADR-0452
title: "Keep numeric aggregate order and result types"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 DISTINCT window SUM and AVG"
code-anchors:
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_adapter/stream.rs (NumericFrames)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_sum.rs"
  - "novarocks/scalar/aggregate-functions/src/aggregate_basic.rs"
  - "novarocks/scalar/functions/src/aggregate_maintenance.rs"
  - "novarocks/sql/planner/src/optimizer/cascades_rules/mv_rewrite/aggregate_rollup.rs"
---

## 问题

相同数值在窗口里多次出现时，哪一行参与求和？当窗口移动时，能否按计数窗口的方式直接从总和中减掉移出的值？

## 背景与执行事实

对 DOUBLE 输入 1e16、1、0、2 取最近三行。[Trino 484](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/operator/window/AggregateWindowFunction.java) 普通 SUM 在第 4 行撤回 1e16 后加 2，得到 2。DISTINCT 从 1、0、2 重算得到 3。对于 BIGINT，按最大值、1、−1 的顺序相加会在第二次输入失败。改为最大值、−1、1 则可以完成。宽总量和计数无法区分这两种输入顺序。

## 考虑过的选项

沿用计数窗口的键次数可以减少滑动帧的工作，但会改变浮点结果和首次溢出。逐帧重算也会丢掉连续前缀和动态左扩的累加顺序。只为窗口扩展类型会让同一实参在分组与窗口上得到不同的公开签名。

## 裁决

1. FE 绑定原实参并检查排序表达式。输入排序对本次调用无效时按 ADR-0430 裁剪，保留 OVER 的顺序、帧和 DISTINCT。分组策略继续由优化器决定。BE 在各自分区内使用已转换的实参，沿用现有查询分配器和窗口历史。
2. 普通窗口按重载能力追加、撤回或重建。支持撤回时先恢复上次排除，移动两端，再排除本次指定的行。无法撤回非有限值时重建。去重窗口按实际贡献顺序保留首次出现的键。旧帧完整保留且重载允许时只加入扩展部分，移出旧行或实际排除时按保留段重建。跨批让出后续做未完成的操作。
3. BIGINT SUM 每次运算都检查范围。DECIMAL SUM 在输出时检查 38 位精度，SQL 模式不抑制错误。AVG 有独立的总量和非空计数，DECIMAL 先对宽总量做除法，按输入标度以 HALF_UP 舍入。REAL 的两项结果都为 REAL。分组、窗口、公开目录和物化视图消费相同的结果类型。
4. 分组去重的整数 SUM 按首次接纳顺序保存不重复的值，按同一顺序发送给合并阶段。各分片的先后仍由实际抵达顺序决定。REAL 的中间状态是 DOUBLE，已舍入的 REAL 小计不能用于跨粒度重汇总。
5. 保留持久化编码。BIGINT SUM 初建和重算时检查每条输入和部分合并。已存宽总量不支持证明逐步运算，禁止用它做有符号增量更新，也不允许将多个已存 BIGINT 和再次求和代替原查询。DECIMAL AVG 不再受除法前收窄总量的限制。

## 接受的妥协（诚实记录）

宽滑动帧可能频繁重算，内存随不同键数增长。包含整数求和的视图可能需要完整刷新。既有视图依赖的 DECIMAL 均值标度及 REAL 结果类型可能改变，用户需按公开类型重新核对声明。

## 何时重新评估

当宽帧重复扫描或完整刷新成为实测瓶颈时，比较替代算法的读取量、内存和可观察的数值、错误行为。只有能保持重载语义的路径才可复用。
