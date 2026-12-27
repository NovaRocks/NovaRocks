---
id: ADR-0420
title: "Bind partition keys before costing pruned joins"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0370
    scope: "Timing of comparison pairing and how inner join outputs can express a hidden probe key. Input proofs, order and partition space remain in force."
    link: "ADR-0370-report-actual-partitions-and-bind-equivalent-join-keys.md"
date: 2026-12-26
provenance:
  - "Discussion: 2026-12-26, partition inheritance through pruned join outputs"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/derive/hash_join.rs (partition_key_bindings, describe_output)"
  - "novarocks/sql/planner/src/optimizer/search.rs (Winner)"
  - "novarocks/sql/planner/src/optimizer/extract.rs (bind_partitioned_keys)"
  - "novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs (bind_join_distribution)"
  - "novarocks/execution/physical-plan/src/join_condition.rs (checked_join_output_distribution)"
---

## 问题

连接只输出后续算子需要的列时，优化器怎样判断还能沿用哪些分区，并把必要的交换计入候选成本？

## 背景与执行事实

连接的输入、比较操作数和输出承担不同职责。比如探测侧按 `a.k` 分区，广播侧用 `b.k` 参与严格相等比较。内连接的每一行都满足等式。只输出 `b.k` 和收入时，按 `b.k` 开窗可以沿用原分区。左外连接中，不同分区的未匹配行都会得到 NULL 的 `b.k`，窗口需要把它们放在一起。

分区连接还有一层区别。右侧若已证明 `b.k = b.other_k`，可以用按 `b.other_k` 分区的输入满足对 `b.k` 的请求。实际比较随之变成 `a.k = b.other_k`。如果裁列后只剩 `b.k`，冻结的比较里就缺少声明这个替换所需的端点。若留下 `b.other_k`，两个端点都能在比较中找到。

## 考虑过的选项

- **原键一旦隐藏就放弃分区，成本否决。** 实现简单，但对有直接等值比较的内连接，紧邻的分区连接或窗口要多传一次数据。
- **按原始 ON 或任意传递等价声明替换，设计否决。** 容易复用更多布局，却可能向物理计划承诺一对没有绑定的操作数。只在提取时决定配对还会让搜索漏算交换。
- **搜索时绑定，按可见列描述输出，采用。** 沿用 [ADR-0370](ADR-0370-report-actual-partitions-and-bind-equivalent-join-keys.md) 的输入证明和按序比较。与 Trino 根据实际输入布局规划交换的做法一致。NovaRocks 的冻结计划要求本地可核验，因此声明只使用绑定后的直接比较。

## 裁决

1. **按实际输入配对。** 每侧独立满足请求。当前 ON 不能证明输入已经分区。分区连接取得双方实际键后，按请求位置逐个消费原比较，把比较序号和实际两端放入候选。广播沿用已绑定比较。先推导可见输出，再检查父请求和计价。提取使用胜出记录，私有键标记和运行时过滤资格随比较移动。
2. **逐位保留原键。** 只从实际继承的分区出发。普通内连接的原键隐藏时，FE 按实际比较顺序找第一个可见、直接、严格相等且类型和哈希表示兼容的对侧列。任一端私有、JSON 规范键、空值安全匹配或未证明的转换都不能用。运行时过滤资格独立决定。保持算法、空间、顺序和重复次数，缺一位就放弃整组保证。其他连接沿用原继承方向，禁止跨补空侧替换。
3. **按绑定值核验。** FE 将胜出位置落实到具体列值，单独记录补交换后的属性。物理计划对声明和定稿用同一规则逐位核对实际端点与输出。隐藏原键时允许放弃可选保证。物理计划不持有私有标记，不根据运行时过滤资格推断私有身份，也不要求选中物理上看似可用的第一个比较。

## 接受的妥协（诚实记录）

只保留当前比较直接支持的替换。即使两个输出值在逻辑上等价，缺少实际端点仍可能多一次交换。这样物理计划和执行端无需携带优化器的等价类或重排历史。

## 何时重新评估

- 若实际负载很少复用替换后的分区，且候选配对明显增加规划耗时，重新比较始终放弃隐藏键与保留直接替换的总成本。
- 若因传递等价缺少直接端点而反复交换大量数据，在物理计划可以独立表达并验证相应依据时，再评估扩大替换范围。
