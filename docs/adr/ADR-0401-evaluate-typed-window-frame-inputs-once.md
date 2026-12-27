---
id: ADR-0401
title: "Evaluate typed window frame inputs once"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0406
    scope: "Rule 4 only. Exact retraction is also available on contiguous frames."
    link: "ADR-0406-share-typed-ordering-and-preserve-window-frames.md"
  - id: ADR-0427
    scope: "Rule 4 only. Allow exact sums to update across actual frame exclusions."
    link: "ADR-0427-advance-windows-by-row-and-frame-readiness.md"
related:
  - "ADR-0400-resolve-window-definitions-before-normalizing-calls.md"
  - "ADR-0274-window-setup-precedes-tracked-batch-output.md"
date: 2026-12-26
provenance:
  - "discussion: TRC-11-18F window frame boundaries and exclusion"
  - "reference: Trino 484 QueryPlanner, RangeFraming and AggregateWindowFunction"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (analyze_window_bound)"
  - "novarocks/execution/physical-plan/src/expression.rs (window_frame_roots)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_window_geometry.rs (frame_table_authored)"
  - "novarocks/scalar/functions/src/window_kernel/retained.rs (WindowFrameRows)"
---

## 问题

偏移可以依赖当前分组行。窗口排序、边界算术和同伴比较需要读到同一次求值得到的键。排除同伴会让同一原始帧在不同行产生不同的输入集。

## 背景与执行事实

对于三个按顺序到达的值 1、2、4，整帧排除当前行后，第二行留下 1、4。取第 2 项得到 4，求和得到 5。若聚合只按原始帧的首尾缓存，第二行可能错误地复用第一行的 2、4。另一个例子是日期减一个月，距离取决于日期和日历，固定行数无法表达。

## 考虑过的选项

在每个函数内解释边界会重复类型选择和同伴查找。预先为每个输出行收集全部成员会让大分区占用平方级空间。先冻结表达式输入、再统一计算原帧和排除位置，可以保留既有的列所有权和选择协议。

## 裁决

1. SQL 分析保留方向与每端的类型。计算排序键先投影成列。RANGE 在独立的投影列中校验偏移，避免排序键为空时算术短路跳过校验。ROWS 和 GROUPS 每端读取校验后的 BIGINT 距离。RANGE 每端读取绑定算术产生的边界与同域比较键，允许两端的类型不同。
2. 每个调用在实参和内部排序项之后依次列出起点、终点的表达式根。包和本地程序校验根的作用域、用途和类型。函数安装只消费帧形状，执行算子保留输入地址和排序方向。包格式变化随集群版本准入规则发布。
3. 执行算子按分区计算半开原始区间。RANGE 以最近边界为搜索起点，允许动态回退。排序的 NaN 位置与边界比较顺序可能不同，搜索必须保留这一行为。
4. 窗口函数和聚合共享至多三个有序保留段。原始空帧、排除后为空和没有实际删除分别可见。累积器只有在输入序列可以按原顺序扩展时才追加，否则依保留段重建。

## 接受的妥协

可回退的边界可能反复穿过整个分区。排除后重建也可能需要平方级工作量。执行保留取消检查和既有资源计量。第 N 项使用有序位置索引，计数使用前缀差。

## 何时重新评估

若排序域可证明单调，或某类聚合具备保持顺序、错误与空集语义的精确移除操作，可针对该域或该类调用减少重复工作。新增帧消费者须同时覆盖跨分区、实际排除及无排除恢复。
