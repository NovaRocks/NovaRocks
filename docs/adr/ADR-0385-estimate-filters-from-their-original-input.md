---
id: ADR-0385
title: "Estimate consecutive filters from the original input and separate evidence from cost"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23 Filter selectivity, distinct counts and temporal comparison units"
code-anchors:
  - "novarocks/sql/planner/src/planning/statistics_bounds.rs (MetricScale, timestamp_coordinate)"
  - "novarocks/sql/planner/src/optimizer/stats.rs (filter_statistics, projected_column)"
  - "novarocks/sql/planner/src/optimizer/stats/filter.rs (normalize, converted_facts, timestamps)"
  - "novarocks/sql/planner/src/optimizer/stats/filter/group.rs (Input::conjunction, Input::union)"
  - "novarocks/sql/planner/src/optimizer/stats/filter/estimate.rs (Lane, interval)"
---

## 问题

优化器怎样估算连续过滤后的行数和列分布，才能让连接代价与自动广播资格各自使用适用的统计？

## 背景与执行事实

同一个条件可能进入 Scan、独立 Filter 或由等价关系推导出来。相邻节点分别套用选择率，会重复扣减同一批行。仅保存过滤后的最小值、最大值和不同值数（NDV），也无法区分集合中间有哪些空缺。

[ADR-0377](ADR-0377-qualify-broadcast-by-grounded-build-size.md) 用单份构建输入的有据大小判断能否自动广播。两种估算共用输出布局，能用于缩小行数的信息各有范围。

| 输入事实 | 计价 | 有据行数 |
|---|---|---|
| 基础行数、适用的 NDV、已知 NULL 比例和边界 | 使用 | 使用 |
| 从列大小或 NDV 推断的 NULL 比例 | 可用 | 忽略 |
| 缺统计时的默认选择率、用整数个数近似 NDV | 可用 | 忽略 |
| 表达式转换 | 按输出域推导 | 仅直接引用和无损整数提升传递原依据 |

例如，两个独立列各有四个等频值。各取一个值时，按组衰减得到 1/4 × 1/2。一个无法估算的跨列条件若把它们连成一组，乘积会变成 1/16，让构建输入的有据大小减半。

## 考虑过的选项

- **沿节点逐次缩放，设计否决。** 实现简单，但谓词下推、拆分和重复推导都能改变同一输入的估算，集合与区间相交时还会丢失成员信息。
- **两路共享分组再剔除默认系数，设计否决。** 能少做一次分组，却保留了无据条件引入的列关联，改变其他条件间的衰减。
- **用 IN 列表长度补足未知 NDV，设计否决。** 列表给出可能出现的值。若只有一个成员实际存在，把两个成员当作连接分母会低估命中行数。
- **保留过滤前的连接键 NDV，成本否决。** 一些外键覆盖完整的查询会更准，但要在各算子维护两套键分布。按年过滤日历表时，沿用多年日期总数也会显著低估事实表的命中比例。

## 裁决

1. **连续过滤从原输入重算。** Memo 保留本段原始列统计、两路行数和谓词引用。Scan 与相邻 Filter 从该输入归并合取项。经过 Project、Limit 或 Join 后使用新输入。只用于文件裁剪的约束不再扣行数。
2. **各路独立分组。** 同列正向集合按原值求交或并，区间保留开闭关系。集合与区间做 OR 时从原成员求交集。每路只连接本路可估算的列，组内相乘，组间沿用衰减。OR 缺少任一支的依据时保留该路原有据行数。否定条件不凭补集取得广播折扣。
3. **传递当前列分布。** 单值命中可确认 NDV 为 1。命中多值且缺 NDV 时保持未知。有 NDV 时按集合或范围收窄，再按本路输出行数截断。下游连接只读取当前分母。
4. **原值决定相等，统计单位决定长度。** 遵循 [ADR-0254](ADR-0254-exact-temporal-values-and-frozen-statement-time.md) 的时间值语义，IN 和 VALUES 按原精度去重，带时区值按瞬时点比较。参照 Trino 484，日期用天，本地时间戳用微秒，带时区时间戳用 UTC 毫秒。负数向下取整。坐标重合时不能仅凭零长度判空。
5. **在转换处处理边界。** 内联表达式和 Project 共用推导。时间戳转日期后清除源边界，TRY_CAST 还清除源 NULL 比例。普通改名保留原列事实。

## 接受的妥协（诚实记录）

正长度的部分交集沿用 Trino 484 的长度比。已知 NDV 除以区间长度小于 0.001 时保留全部非空行。密度随统计单位变化，缺 NDV 时无法识别稀疏分布。例如 20 亿行仅含 0 与 1,000,000，缺 NDV 时小于 10 的行数估成 2 万，可能获准广播。有据行数仍是估计值，执行期内存约束继续生效。

重放需要保留本段输入和谓词引用，长过滤链会增加规划工作量。统计单位内的极窄区间仍按单点近似。过滤后截断键的 NDV 会高估部分星型连接。

## 何时重新评估

若生产查询反复因缺 NDV 的稀疏列误选广播，结合实际键分布、统计采集成本和构建内存重新评估密度处理。若外键覆盖造成的连接误差持续主导选序，比较额外键分布的维护成本与收益。若规划剖析显示长过滤链重放占据主要开销，再评估复用已归并条件。
