---
id: ADR-0502
title: "Reorder directional matches with inner joins in one memo region"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0386]
date: 2027-01-02
provenance:
  - "discussion: 2026-12-31 Joint enumeration of inner, semi and anti joins"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/join_reorder/region.rs (Finder::expand_match)"
  - "novarocks/sql/planner/src/optimizer/join_reorder/partitions.rs (JoinSets::splits)"
  - "novarocks/sql/planner/src/optimizer/join_reorder.rs (Pass::enumerate)"
  - "novarocks/sql/planner/src/optimizer/stats.rs (estimate_logical_join)"
---

## 问题

在一组内连接中，存在性筛选可以提前到哪里？哪些连接顺序能一起比较成本？

## 背景与执行事实

FE 在逻辑改写后才看到某个谓词是否成为普通左半连接或左反连接。每条左行最多输出一次。右边要有**同一行**满足所有匹配条件才算命中。例如查找同一订单的其他供应商，仅有同订单同供应商和不同订单不同供应商两行，仍然没有命中。反连接此时保留左行。

普通内连接的条件可用于连接两个输入。匹配条件则只能检查已凑齐的左行。若条件读 A、B 两表，匹配侧 C 不能帮 A 和 B 连通。若它们只能经 D 相连，必须先得到含 A、B、D 的左行。

`Pass::enumerate` 按输入出现位置的集合登记等价组。每个组固定输出和统计。物理搜索还会比较已有分区、交换、广播和哈希表构建方向。即使右边很小，过早执行也可能传输更多数据。

## 考虑过的选项

- **一律提前或留在原位，设计否决。** 固定顺序无法让物理搜索比较提前筛行和先做高选择性内连接的代价。
- **拆成普通连接边，设计否决。** 这允许不同的右行分别满足条件，还会改变重复数、反连接左侧条件和 NULL 的含义。
- **在同一轮枚举有方向的匹配，采用。** 参考 DuckDB 按集合检查依赖的做法和 CockroachDB 对合法切分的判断，保留现有 Memo 和投影划分。右侧内部仍能单独优化。
- **另做一轮纯内连接划分，成本否决。** 能补回部分跨段顺序，但会重复构造候选并增加规划开销。

## 裁决

本条部分替代 [ADR-0386](ADR-0386-enumerate-connected-join-splits-in-the-memo.md) 裁决 2。登记范围扩展为区域内每个可构造输入集合的全部合法切分。

1. **一处匹配占一个输入位。** 普通左半连接、左反连接的整个右子树各占一位。只在对应匹配的右侧单独使用，保留种类、方向和完整条件，输出仅取左侧。标记、空值感知反连接、外连接和未解除的相关引用各守原边界。
2. **按完整条件确定左侧依赖。** 收齐含残余、单侧判断和计算列在内的所有左来源。匹配切分的左子组须已可用，普通切分两侧各含普通输入且由内连接条件连通。每次只扩展已登记的集合。未执行的条件所读列保留到用完，匹配右列不进入上层输出。
3. **保留可错表达式的保护。** 可能报错的匹配依赖原左子树的全部输入，包括先前已执行且不输出列的匹配。原先的内连接或过滤若会把保护条件推迟到顶部，在该处停止展开。不得把可错投影提前到半反连接淘汰的行上。[ADR-0393](ADR-0393-reorder-joins-through-projections-in-two-partitions.md) 裁决 1 对可错计算的许可只适用于内连接之间。易变调用、策略和断言保持原有边界。
4. **共用一段的上限。** 半反连接与内连接一起计入 `max_reordered_joins`。沿用 Trino 的默认 8 个连接和既有 2 至 62 的范围，最多 63 个输入由单个 `u64` 表示。超出时按原树分段，保留原逻辑树。只有 `AUTOMATIC` 考虑联合重排。禁用 `ReorderSemiAntiJoins` 后，内连接仍可重排。

## 接受的妥协（诚实记录）

上限为 2 时，`((A ⋈ B) ⋈ D) ⋉ C` 可把 AB 当成一个输入，失去先连 A 和 D 的机会。新增顺序也会放大估算偏差。半连接残余的选择率没有刻画同键多次命中的机会，反连接仍按 0.4 估算保留率。每个子集沿用计价和有据统计分别取较小值的规则。保留更多候选不保证更快。

## 何时重新评估

若分段反复让原先更便宜的内连接顺序不可达，比较增加纯内连接划分的收益、规划时间和组数。若同键多行或反连接保留率的偏差反复改变获胜顺序，用真实输入行数、匹配率和交换量检验估算公式。若规划成本主要来自密集匹配，先量出各层的子集和切分数再调整搜索方式。
