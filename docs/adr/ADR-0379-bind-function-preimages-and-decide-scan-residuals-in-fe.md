---
id: ADR-0379
title: "Bind preimages to scalar overloads and decide scan residuals in the FE"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0327]
date: 2026-12-24
provenance:
  - "design: calendar predicate ranges, 2026-12-23, revision 8, SHA-256 5d95ef0016049e392b35368b323b37d1654f11d75406fe50422ebe9858872ffc"
code-anchors:
  - "novarocks/scalar/functions/src/pure_catalogue.rs (PureOverloadDeclaration::bind_preimage)"
  - "novarocks/scalar/functions/src/date_shift/preimage.rs (Mapping)"
  - "novarocks/sql/planner/src/common/preimage.rs (analyze)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/calendar_preimage.rs (RewriteCalendarPreimage)"
  - "novarocks/sql/planner/src/compiler/completion_predicate/translation.rs (Resolver::preimage_atom)"
  - "novarocks/sql/planner/src/compiler/delete_absorption.rs (probe_delete_absorption)"
  - "novarocks/server/coordinator/src/query_execution/connector_read_facts.rs (entire_filter_exact)"
  - "novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs (lower_scan)"
---

## 问题

函数比较在什么条件下可以改写成输入范围、用于扫描裁剪或代替原 SQL 过滤，谁负责决定最终还要计算哪些谓词？

## 背景与执行事实

`year(d) = 1995` 在 DATE 列上的原像是从 1995 年元旦起、到 1996 年元旦前的日期集合。原像回答哪些非空输入会让函数结果落入给定范围。**精确性**描述正常返回时集合是否恰好吻合，**全域正常**表示这次调用对每个合法输入都能正常返回。两者独立。区间可以为空，无法推导时则要保留原条件。

| 决定 | 所需事实 | 例子 |
|---|---|---|
| 选中重载能否反推 | 实际输入和结果声明、链上参数位置、其余常量参数 | 同为 `date_trunc('hour', x)`，无时区 TIMESTAMP 支持，DATE 不支持 |
| 改写能否保持三值 | 整链精确，输入可共享，捕获范围内还须全域正常 | `year(d) = 1995` 可写成两个比较，d 为 NULL 时仍返回 NULL |
| 扫描列域能否排除行 | 本扫描的源列，TRUE 行没有遗漏 | `year(d) IN (1995, 1997)` 可提交两段日期范围，SQL 仍可按哈希查找 |
| 能否省去原 SQL 根 | 提交的每项都合格，实际约束没有放宽，Connector 完整吸收 | 跨列 OR 可能丢失配对关系，即使 Connector 执行了全部列域，仍需 SQL 过滤 |

例如，先把 TIMESTAMP(6) 扩宽成 TIMESTAMP(7)，再判断结果是否早于 `1995-01-01 00:00:00.0000001`。回到微秒精度，严格上界是 `1995-01-01 00:00:00.000001`。如果输入又是按月截断的结果，继续向内求原像得到二月一日零点之前的范围。先按存储精度截掉小数会漏掉整个一月。

## 考虑过的选项

- **在 SQL 逐个识别日期函数，设计否决。** 独立规则容易写出常见年度范围，但会让单位、类型对、精度和错误边界多出一套解释。采用选中重载提供原像的方式，沿用实际绑定身份。
- **只提取扫描域，设计否决。** 这种方式无需重建表达式，投影、连接和物化视图匹配却无法共用普通列比较。采用 [Trino 的共享分析方式](https://github.com/trinodb/trino/blob/2162c006a7171d90305e21d1b2dd2fd47ef72b2a/core/trino-main/src/main/java/io/trino/sql/planner/ComparisonPreimages.java)，精确改写和允许偏宽的提取各自调用同一分析器。
- **将短 IN 展开成区间，成本否决。** Trino 对短列表允许展开。这里的常量 IN 已能做哈希查找，展开 n 段后每行可能要做 2n 次比较。保留区间提取收益，只改写逐点映射的列表。
- **为报错输入另写分支，成本否决。** 分支可保住极值输入原有的错误，但每种转换和周期都要额外区分失败区间。Trino 分别投影 TRUE 与 FALSE 域并拒绝重叠。这里在普通位置接受下述两类错误可见性的变化，在 TRY 内要求证明全域正常。**将同样的放宽用于 TRY，设计否决。** 被捕获的 NULL 会参与分支和写入选择。
- **保留物理包中的谓词保证并在 BE 复核，设计否决。** 复核形状能发现一部分错误计划，却无法发现 Connector 错把部分吸收报告为完整吸收。同版 FE 和 BE 重复同一判定，每增加一种可撤除形状还需同步修改两端校验和编解码。采用 [Trino 在规划阶段决定剩余过滤](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/iterative/rule/PushPredicateIntoTableScan.java) 的分工。Trino 可按列确定已执行域，NovaRocks 保留整组决定，**逐项撤除待评估**。

## 裁决

1. **先绑定整链，再求区间。** 函数包在标量重载登记原像，SQL 沿已选重载逐层核对声明、参数和严格 NULL 对应。调用须不可变、无实例状态、无可观察效果且不依赖会话环境。链外实参须为非空定型常量。即使外层原像为空或只问 IS NULL，也不能跳过内层非法单位、文本转换或来源检查。每层按自己的输入声明处理开闭界、步长和越界，交给下一层。精度扩宽走同一接口，移除 SQL 的专用识别。端点无法推导时放弃该项优化。无效绑定、取消、期限及资源错误沿原编译路径报告。
2. **共享分析，分开消费。** `analyze` 通过标量树和定型表达式两个只读视图工作。常量折叠后的 `RewriteCalendarPreimage` 只用精确结果，按输入类型重新绑定比较与 IN。列表逐点求原像，需展开区间时保留整项。用同一类型的合法界 k 构造 `x < k AND x >= k` 表达空集，换成 OR 表达全部非 NULL 输入。两式在 x 为 NULL 时都返回 NULL。多次引用复杂输入时用新的 `Let` 初始化一次，比较读取 `LocalValue`。直接列与原有局部引用可以复用。
3. **按捕获作用域决定改写。** 采用方案 B。按 `ArgumentControl::Try` 识别受保护的子树，缓存改写结果时区分捕获状态和局部定义环境。TRY 内只有整链全域正常才可替换，未知时保留。例如 `TRY(year(d) = 1995)` 内的年度比较可改写，外层 TRY 保留。TRY_CAST 只捕获本次转换错误，源表达式沿用外层作用域，遵守 [ADR-0252](ADR-0252-trino-casts-and-row-error-scopes.md)。查询、物化视图匹配和 DELETE 探测保留同一作用域规则。按当前查询设置处理视图定义，已存结果保持原值。
4. **扫描独立提取必要条件。** 即使改写关闭，扫描仍沿局部定义解析到本扫描列，不穿透 TRY 或 TRY_CAST。精确比较和 IN 可对非 NULL 域取补，NULL 判断单独处理。偏宽结果只可正向裁剪，含 NULL 的 IN 或 NOT IN 整项保留。超过已有域容量时保留该根，继续处理独立条件。
5. **FE 整组决定读取残式。** 比较与 IN 要求根重载和类型吻合、常量非空、另一侧为直接列或到达该列的精确原像链。IS NULL 和 IS NOT NULL 仅在直接列上可撤除。复合根即使精确也保留。`entire_filter_exact` 要求提交非空、未放宽、每项均有资格、Connector 回答 Exact、剩余域为 all 且剩余表达式为 TRUE。FE 按原位置核对缺项、多项、重复及整组一致性。已提交项整组撤除或整组保留，未提交项始终保留。EXPLAIN 中的 `extraction_exact`、`exact_eligible`、`disposition`、`sql_guarantee` 分别表示提取精确性、资格、原始处置和最终决定。
6. **物理包只保留需要执行的 SQL 根。** 数据关系和元数据关系共用 FE 决定。移除 `PredicateGuarantee`、`PredicateGuaranteeKind`、对应表达式根、编解码、两端复核、LocalCompiler 一致性检查和 EXPLAIN 保证行。原字段名与编号在 `DataRelation` 第 5 号和 `MetadataRelation` 第 6 号保留，按 [ADR-0295](ADR-0295-admit-native-backends-by-release-version.md) 同版发布。残式仍检查类型、绑定、重复和自引用。[ADR-0375](ADR-0375-share-scan-payloads-and-freeze-predicates-by-use.md) 的 Connector 私有条件、必要投影与谓词列绑定继续生效，包括只用于过滤的列。
7. **变更按原提交协议证明。** DELETE 可独立判空。其余带条件的元数据删除须精确覆盖所有原项、提交未放宽并完整吸收，允许精确复合式。按 [ADR-0260](ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md) 在每轮基准上以原字段重证整文件。行级 UPDATE 和 DELETE 复用扫描提取，按 [Iceberg 行级变更 ADR-0244](ADR-0244-iceberg-row-dml-conflict-validation.md) 结合实际写出分区、隔离级别和历史窗口核对冲突。MERGE 的外连接 ON 条件仍受原下推限制。

**对原规则的部分替代。** [ADR-0327](ADR-0327-separate-predicate-movement-from-scan-constraints.md) 的 R1 和 R3 允许对下文列出的两类调用自身的报错输入做原像改写、推导和撤除，范围仅限普通位置。「读取和变更」扩展到精确原像链，撤除责任归 FE，物理包格式随之改变。其它表达式的求值需求、移动和重放限制、内部断言、runtime filter 的推导和放置、执行器求值顺序与函数执行 ABI 均保留原约束。

## 接受的妥协（诚实记录）

- **普通写入可能由失败变为提交。** 仅放宽 `date_trunc` 在类型下界截到不可表示的周期起点，以及 DATE 转无时区 TIMESTAMP 的午夜溢出。例如 `DELETE FROM t WHERE date_trunc('year', d) < DATE '1995-01-01'` 经改写可能删除 `DATE '-5877641-06-23'`。非法单位、文本解析失败和其它未支持调用不在例外内。
- **保护 TRY 会少做部分改写。** 当 d 为 `DATE '+5881580-07-11'` 时，`TRY(CAST(d AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00')` 返回 NULL。若换成 `TRY(d >= DATE '1995-01-02')` 就会得到 TRUE，可能执行原本跳过的除零分支或删掉这行。两个表达式也不能互用物化视图中的已存值。
- **固定快照上的等价不保证并发结果相同。** 两条匹配行之后又追加一条匹配行。元数据删除遇到确定的 Catalog 竞争，重试后可删除三条并报告 3。若新文件只部分匹配，整文件证明失败则提交冲突。行级 snapshot 可只删除原两条，serializable 会检查新增文件，可能冲突。
- **整组保留会重复过滤。** 例如 `(region='EU' AND year(d)=1995) OR (region='US' AND year(d)=1997)` 提取的列域还包含 EU 的 1997 年行。即使 Connector 完整执行这些域，SQL 仍须检查配对，同组其它已提交条件也要保留。Connector 对其吸收结果负责，BE 不再独立重建已撤除的条件。

## 何时重新评估

- 若常量 IN 的执行方式改变，或真实列表的比较成本与裁剪收益表明短列表展开更便宜，重新评估展开策略。
- 若错误可见性成为写入契约，或函数可低成本表达准确的失败区间，重新评估普通位置的两项放宽。新增可能失败的重载须单独裁决其错误范围。
- 若混合精确和偏宽提交频繁造成昂贵的残式重算，且协商能说明各原项的实际覆盖，再评估逐项撤除。
- 若允许跨版本独立执行计划包，或 Connector 能提供可独立核验的吸收证据，重新评估包内证明的内容和责任。
