---
id: ADR-0476
title: "Wrap grouped aggregates that need each DISTINCT row once"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related:
  - "ADR-0322-author-scalar-functions-through-one-registration.md"
  - "ADR-0430-count-distinct-values-in-retained-window-frames.md"
  - "ADR-0467-complete-aggregate-groups-on-every-driver-of-a-task.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-30 DISTINCT for ordinary grouped aggregates"
  - "Trino 484, e2d50bb733e193607c44be84ad80ce2430ba1d01, DistinctAccumulatorFactory and AggregationNode"
code-anchors:
  - "novarocks/scalar/functions/src/aggregate_maintenance.rs (AggregateSemantics::distinct_mode)"
  - "novarocks/scalar/functions/src/aggregate_distinct_input.rs (install, DistinctInput)"
  - "novarocks/scalar/functions/src/aggregate_distinct_key/set.rs (DistinctKeys::admit_row)"
  - "novarocks/scalar/functions/src/pure_catalogue.rs (install_aggregate)"
---

## 问题

分组聚合写了 `DISTINCT` 时，重复的行由谁去掉？新增一个聚合函数时要为此写什么？

## 背景与执行事实

`DISTINCT` 按一次调用的整行实参去重，范围是一组。`FILTER` 先于它生效，`max(DISTINCT x, n)` 的键是 `(x, n)`。相等按分组规则判断，NULL 与 NULL 相同，NaN 与 NaN 相同，正负零相同。

聚合重载对重复行的反应分三类，由 `AggregateSemantics::distinct_mode` 给出。

| 处理方式 | 重载 | 能否多阶段执行 |
|---|---|---|
| 自带去重状态 | `count`、`sum`、`avg`、`array_agg`、`listagg`、`bitwise_and_agg`、`bitwise_or_agg`、`bitwise_xor_agg`、`checksum`、`geometric_mean`、`skewness`、`kurtosis`、`regr_slope`、`regr_intercept`、`histogram`、`multimap_agg`、`numeric_histogram`、`approx_set`、`qdigest_agg`、`tdigest_agg`、`make_set_digest` | 由实现决定 |
| 重复不影响结果 | 单参 `min` 和 `max`、`min_by`、`max_by`、`bool_and`、`every`、`bool_or`、`approx_distinct`、`map_agg`、`map_union`、`any_value`、`arbitrary` | 由实现决定 |
| 由引擎包装 | `min(x, n)`、`max(x, n)`、`count_if`、`variance`、`var_samp`、`var_pop`、`stddev`、`stddev_samp`、`stddev_pop`、`corr`、`covar_pop`、`covar_samp`、`approx_percentile`、`approx_most_frequent` | 只能单阶段 |
| 实参不可比较 | `reduce_agg`、`merge`、`merge_set_digest` | 分析时以 `TYPE_MISMATCH` 拒绝 |

`count`、`sum` 和 `avg` 的分组 DISTINCT 会绑定到各自的隐藏重载，例如 `multi_distinct_count`。没有登记语义的重载按包装处理。

包装后的状态是原状态加一个已见行集合。集合无法随中间结果交给下一阶段，两个局部结果合并时也就无从判断重复。

## 考虑过的选项

**每个聚合自己实现。** 状态可以做得更紧凑，也能支持多阶段。代价是每个新函数都要写一遍，漏写时重复行会悄悄进入结果。按成本否决其作为默认做法，已有的专用实现保留。

**改写成先分组去重再聚合。** 不同调用的 DISTINCT 列不同，需要展开输入并多次分组。规划器对部分无分组键的调用已经这样做。要覆盖所有函数，须处理每次调用各自的 FILTER 和 NULL。按成本否决。

**由聚合算子为调用统一去重。** 算子要认识每个调用的修饰词，函数的内存计量和行错误也要另接一条路径。按设计否决，去重属于一次函数调用的语义。

**在函数准备处包装。** Trino 采用同样的分工，`DistinctAccumulatorFactory` 在普通累加器外面按组和实参标记首次出现，带 DISTINCT 的聚合不当作可分解聚合。采纳。

## 裁决

1. **每种语义只有一个处理方式。** `distinct_mode` 是穷尽匹配，新增语义时必须表态，不设通配分支。没有语义的重载默认包装，漏登记只会多花内存，不会给出错误结果。
2. **包装只安装在一处。** `install_aggregate` 是分组聚合内核变成句柄的唯一位置。函数作者不判断自己是否被包装，也不为 DISTINCT 另设准入开关。
3. **包装的调用只有 SINGLE 阶段。** 其他阶段准备时直接报错。包装不提供本地分段、状态分叉，也不接受编码列，避免绕过已见行集合。
4. **首次出现的行走原路径。** 取值、NULL 规则、行错误和最终结果都由原内核负责。包装逐个转发内核接口中带默认实现的方法，新增这类方法时要同时决定包装怎样处理。
5. **已见行集合计入本组状态。** 它与原状态用同一个宿主分配器，随组释放。没有写 DISTINCT 的调用不创建它。

窗口聚合不走包装。帧会移出行，去重由窗口适配器按帧维护，见 [ADR-0430](ADR-0430-count-distinct-values-in-retained-window-frames.md)。

## 接受的妥协（诚实记录）

- 包装的调用在远端交换前不能预聚合，全部输入行都要送到完成分组的 Task。
- 每组保存所有不同的实参行，内存随不同行数增长，受查询内存限制约束。`approx_percentile(DISTINCT x, p)` 因此失去近似算法省内存的好处，Trino 484 也是如此。
- 多个调用使用相同的 DISTINCT 实参时，各自保存一份集合。
- 常量实参也写进键。写进键只增加少量字节，换来键与实参一一对应。

## 何时重新评估

- 测量显示包装调用的交换或集合内存成为常见查询的主要开销。届时为该函数实现可合并的专用状态，或由规划器先行去重。
- 同一查询里多个调用共享 DISTINCT 实参的情形变得常见，值得共用一份集合。
- 出现第四种处理方式，例如能把已见行集合写进中间状态。
