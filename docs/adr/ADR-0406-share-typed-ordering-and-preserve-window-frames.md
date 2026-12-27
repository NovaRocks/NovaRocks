---
id: ADR-0406
title: "Share typed ordering and preserve window frames"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0422
    scope: "Rule 6 only. Allow exact sums to update across actual frame exclusions."
    link: "ADR-0422-advance-windows-by-row-and-frame-readiness.md"
partially-supersedes:
  - id: ADR-0364
    scope: "Rule 3 and the cost of moving frames. Preserve the original call and direction. Exact window sums can retract."
    link: "ADR-0364-preserve-grouping-before-pruning-aggregate-order.md"
  - id: ADR-0401
    scope: "Rule 4 only. Permit exact retraction in a contiguous frame without exclusions."
    link: "ADR-0401-evaluate-typed-window-frame-inputs-once.md"
related:
  - "ADR-0400-resolve-window-definitions-before-normalizing-calls.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26, ordering, partition placement and moving windows"
  - "reference: Trino 484 QueryPlanner, SortOrder and AggregateWindowFunction"
code-anchors:
  - "novarocks/scalar/value-arrays/src/hash_eq/key/order.rs (compare_at, write)"
  - "novarocks/sql/planner/src/planner/logical/build/window.rs (project_window_inputs, build_groups)"
  - "novarocks/sql/planner/src/optimizer/derive/mod.rs (needed_enforcers)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_adapter.rs (FrameChange)"
---

## 问题

同一条 SQL 里的排序、分区、排名、帧和聚合怎样使用同一份键值，又各自保留所需的相等关系、输入次序和错误语义？

## 背景与执行事实

排序既决定 LIMIT 留下哪几行，也决定同伴、聚合输入序列和窗口内当前行的位置。分区还要求相等的键到达同一消费实例。即使载体都是二进制，NUMBER、普通字节和带符号的大整数也不能共用裸字节次序。

| SQL 次序 | 浮点排列 |
| --- | --- |
| ASC NULLS FIRST | NULL、NaN、数值升序 |
| ASC NULLS LAST | 数值升序、NaN、NULL |
| DESC NULLS FIRST | NULL、数值降序、NaN |
| DESC NULLS LAST | NaN、数值降序、NULL |

例如只有 1 和 NaN 时，升序 NULLS LAST 和降序 NULLS FIRST 都产生 1、NaN。从当前行到末行的 LAST_VALUE 两次都取 NaN。改成反向前缀的 FIRST_VALUE 两次都取 1。即使首尾函数能互换，排序也未必能反转。

## 考虑过的选项

- **采用按类型比较和编码。** 按 Trino 484 的四种浮点次序实现关系排序。比较器读列或留存值，排序和 TopN 需要可跨批比较的字节键。两种操作用同一套叶值规则，按次序和相等关系互验。
- **设计否决，按载体排序或反转后缀。** 载体无法说明 CHAR 的虚拟空格和时区值的比较域。反转会改变上例的结果，还可能改变并列行的相对位置和聚合求值顺序。
- **设计否决，执行时按窗口调用自行重排。** 同一个窗口的 row_number 和 lag 可能把不同记录当作第一行。交换前的有序性也无法证明接收端已经有序。
- **成本否决，为全部滑动聚合维护随机删除索引。** 许多调用只需保留一个状态，浮点部分和无法精确相减。先沿用 Trino 的重叠区间选择办法，只给能精确移出的状态开通这条路径。
- **待评估，按代价枚举窗口组顺序。** 目前按键序列确定次序，优先复用前缀分布，单实例组放到最后。此顺序避免先汇集全部数据，但未必使网络流量最小。

## 裁决

1. **统一 SQL 缺省。** 普通、窗口和两种聚合调用内的 ORDER BY 省略空值位置时，升降序都取 NULLS LAST。显式位置优先。旧的隐式升序可能改变分页、排名和有序聚合的结果。内部的分区前缀仍用 ASC NULLS FIRST。
2. **按声明签发有序键。** ARRAY 和 ROW 逐项比较，嵌套空值沿用该列的无序值规则。NaN 之间、正负零之间各自并列，输出保留入选原值。MAP 及递归含 MAP 的类型不作排序键和窗口分区键，仍可携带和按原合同分组。谓词、RANGE 边界、极值选择和排序各用自己的关系。CHAR 生产者去掉声明宽度内的尾随空格，显示时补齐，极值按声明宽度比较。交换沿用共享哈希，相等的键按同一算法到达同一目的地。
3. **先绑定键，再按序列归组。** 每个命名键按定义身份投影一次，继承复用，独立的易变表达式分别求值。只有语义相等且能共享求值的表达式才合用投影。按完整分区列、排序列、方向和空值位置归组，帧属于调用。相同分区列的组相邻，短前缀在先，汇集组最后，按原列身份恢复输出。
4. **先满足共置，再检查顺序。** 只有分布推导可略去已证明的常量和顶层 UNKNOWN。无剩余键时汇集，否则按剩余键要求共置，兼容的更粗分布可以复用。普通交换丢失顺序，优化器再按完整分区及排序前缀补排，各步各计一次成本。执行器读取已排序的输入。运行时过滤器和分组 TopN 仍需独立满足各自的类型与状态条件。
5. **保留原调用和原帧。** 命名窗口仍按 ADR-0400 解析。保留选定重载、方向、起止端、排除和缺省帧的身份。按窗口排序键识别同伴，按 ADR-0401 的类型化算术和比较键搜索 RANGE 边界。聚合先验证调用内排序，再由选定重载决定是否忽略它。保留次序的调用按自己的键读帧内成员，不能用 OVER 的顺序代替。
6. **按区间复用累积器。** 无实际排除的连续帧可复用相同区间，或在左端不变时按原序追加。已安装的布尔和整数、LARGEINT 及 Decimal128 的精确 SUM 可以撤回。重叠行数多于离开行数时先减后加，其余情形重建。只在生成帧结果时按结果类型检查溢出。发生实际排除时按保留段重建，停止沿用连续状态。COUNT 用前缀差。

## 接受的妥协（诚实记录）

不同签名可能多次交换和排序，投影也要携带后续组使用的隐藏列。独立编码增加了维护工作，编码字节只在本次执行中有意义。只有没有实际排除、两端单调不减的精确 SUM 才保证每个分区至多两倍行数的更新。浮点、动态回退和排除等情况仍可能反复读长帧。方向或相等关系变化还会影响旧物化结果，升级时需核对依赖并全量重算受影响的结果。

## 何时重新评估

- 当实际计划显示重复交换主导多窗口查询耗时，再比较代价枚举和前缀排序的收益。
- 当长滑动帧的重建占主要开销，再评估删除索引或分段状态，逐重载核对舍入、溢出、排除和错误先后。
- 接入新的值域、跨批归并或新的交换算法时，复验直接比较、编码、并列与共置。若要恢复某类反转，先证明全域逆序、同伴位置、原调用结果和必要求值等价。
