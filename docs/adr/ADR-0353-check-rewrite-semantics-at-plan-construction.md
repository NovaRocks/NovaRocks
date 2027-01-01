---
id: ADR-0353
title: "Check rewrite semantics at plan construction and bind fragment inputs directly"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0371
    scope: "Rule 4 only for runtime-filter cuts. The FE checks cross-fragment relationships and each package carries only local endpoints, binding IDs and local witnesses. Independent local validation, ordered export and the other construction rules remain active."
    link: "ADR-0371-bind-runtime-filters-on-fragment-endpoints.md"
  - id: ADR-0481
    scope: "Activation as a fact each fragment needs to run a filter. The checks at plan construction remain."
    link: "ADR-0481-wait-for-runtime-filters-once-before-the-first-split.md"
partially-supersedes:
  - id: ADR-0253
    scope: "Explicit intermediate columns replace aggregate sequence tracking. Per-call FILTER and state semantics remain active."
    link: "ADR-0253-aggregate-filters-select-original-rows-per-call.md"
  - id: ADR-0293
    scope: "Generate both LIMIT stages together and check direct ports. Exclusive delivery, observations and withdrawal remain active."
    link: "ADR-0293-partial-limits-pair-with-exclusive-demand-driven-gathers.md"
date: 2026-12-19
provenance:
  - "discussion: 2026-12-19 物理计划生成、端点绑定与独立片段校验"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/cascades_rules/topn_compactness.rs (remap_sort_keys_through_union)"
  - "novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs (lower_hash_aggregate, append_limit_gather, materialize_runtime_filter)"
  - "novarocks/execution/physical-plan/src/validation/limit.rs (validate_limit_cuts)"
  - "novarocks/execution/physical-plan/src/validation/cuts.rs (FragmentCutDerivation)"
---

## 问题

分布式计划经过多轮改写和切分，谁能判断改写保留了原查询的含义，独立执行一个片段还需要检查什么？

## 背景与执行事实

同一个查询里可以有两个同型 SUM。交换把中间列按 B、A 发送后，两个归约都可以成功解码任意一列。
只有生成分阶段调用时还知道每一项对应哪个原表达式。排序键经过 UNION 分支投影、JSON 分组挑选代表行、
连接探测经过等值传递时也有相似的歧义。

| 决定 | 生成时可用的事实 | 执行所需的事实 |
|---|---|---|
| TopN | 原排序、分支有序输出、偏移、分组唯一性与完整贡献 | 局部阶段、可用键、方向、NULL 次序、窗口、分布和重数 |
| 聚合 | 各调用选择原行或指定中间列，FILTER 只作用于该调用的原行 | 实参、状态解释与格式、完整组键、返回类型 |
| 无序 LIMIT | 本次前缀与最终窗口、输入是否独占 | 发送根、唯一出边、按需 Gather、直接接收、撤回与观测 |
| JSON | 从原值同时产生规范键和原行，补 NULL 后按完整元组取代表 | 导入列、实际载体、可空性和输出 |
| 运行时过滤器 | 移动所经算子是否允许过滤、探测列与见证、指定范围的覆盖与独占 | 生产端、消费端、比较域、全局编号、激活和完成条件 |

## 考虑过的选项

- **成本否决**。给每个阶段分配序列，保存探测的完整路径，在全图上逐条证明来源。
  它可以发现一部分构造错误，但无法识别所有同型列互换。共享子图有多条到达路线，按路线重复处理会放大输入，
  额外的固定步数还会拒绝合法计划。
- **设计否决**。只认类型相等，省去实际端口和授权检查。同型状态可以有不同的解释，错误的过滤位置可能丢行，
  普通空域也不能授权跳过扫描。
- **采用**。沿用 Trino 484 的分支映射、显式中间符号和局部依赖检查方式。NovaRocks 的分组 TopN
  可直接归约状态，内容需求跨一条流，指定范围允许跳过枚举。分别检查这些执行条件，防止丢贡献、取错列和越权跳读。

## 裁决

1. **同次构造**。从同一排序要求派生各分支的键和受检前缀。最终偏移只用一次。别名不能增加独立分组键，
   分支内唯一不能推出合并后唯一。分组裁剪保留完整分组键和每项状态对应的归约。无序 LIMIT 同次生成两端，
   继续用编号关联观测。ADR-0293 的独占交付和撤回规则继续生效。
2. **按列合并**。每个合并调用显式指定中间列，交换和投影沿实际映射传递。按 ADR-0253 保留原行 FILTER、
   空状态与分组集语义。JSON 的等值键与代表行共用原表达式，选定完整代表行后才求 HAVING。
3. **按端点绑定**。放置时检查连接侧、空扩展、错误可见性、列映射和共享边界。缺候选前提时可放弃改写，
   已选位置矛盾须报错。有序阈值只认实际直接父级及单键约束。内容需求只认第二输入对应的唯一流和同序号根扫描列。
   FE 在原计划上确认指定范围，只允许同一执行、范围、扫描的空域授权替代枚举。
4. **按需导出**。先检查结构、引用和环。展示在原控制和预算下借用边与绑定。冻结逐片段预检、导出并编码，
   保留重复位置和全局编号，每份独立包都要能单独校验。重复输出照实累计。控制失败立即停止并保留首因。

## 接受的妥协（诚实记录）

独立构造者承担与 SQL 生成器相同的语义责任。局部检查不能发现构造者一致地写错了两端的同型列。
因此需要既检查真实生成结果，也用独立答案核对跨端查询。独立包可能重复携带同一过滤器的描述。
逐个编码减少同时存活的中间包，最终编码产物仍随全部输出增长。

## 何时重新评估

出现独立的不受信计划作者，或实证一类跨端错误无法通过生成约束和结果测试控制时，重新衡量额外来源证明的收益与成本。
引入共享发送的新交付语义、多跳内容需求或跨执行复用范围授权时，应先重新定义直接关系和可用权限。
