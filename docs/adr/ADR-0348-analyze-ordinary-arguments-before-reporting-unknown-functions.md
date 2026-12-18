---
id: ADR-0348
title: "Analyze ordinary arguments before reporting unknown functions"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0322
    scope: "Rule 5 only, diagnostic order for ordinary unknown calls. Keep family diagnostics, overload selection, argument count and ordering."
    link: "ADR-0322-author-scalar-functions-through-one-registration.md"
date: 2026-12-18
provenance:
  - "discussion: 2026-12-18, SQL function visibility and the first argument error"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (FunctionMetadata::is_plain_call, AnalyzerContext::analyze_function_from_metadata)"
  - "novarocks/sql/planner/src/compiler/scalar_presence_catalog.rs (name_diagnostic)"
---

## 问题

普通调用没有可见候选，实参又含有错误时，FE 应先报告哪个错误，位置指向哪里？

## 背景与执行事实

分析器可以先查语句目录决定如何分析实参。直接作为实参的 lambda 需要候选提供形参类型。
同一表达式中的普通列引用已有作用域，分析它们无需先选中外层函数。

| 入口 | 分析器可用的事实 |
|---|---|
| `FunctionMetadata::is_plain_call` | 原始位置参数调用，无 DISTINCT、调用内 ORDER BY、FILTER、OVER 或空值修饰。解析器已合并 ALL 和省略量词两种写法 |
| `SqlFunctionCatalog` | 当前语句能识别的标量、公开聚合与窗口函数、函数族提供的名称诊断。内部聚合的安装身份本身不授予 SQL 可见性 |
| `AnalyzerContext::analyze_expr` | 在原作用域分析每个实参，保留产生错误的子表达式位置。已知内层高阶调用可以自行绑定回调，子查询可能只产生占位 |

## 考虑过的选项

- **采用按源顺序求型。** [Trino 484 的调用分析](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/analyzer/ExpressionAnalyzer.java#L1884-L1917)先取得实参类型再解析重载，[取类型时](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/analyzer/ExpressionAnalyzer.java#L2711-L2751)延后处理直接 lambda。这样普通实参的首错与有无直接 lambda 无关。
- **按拼写登记错误顺序，设计否决。** 能保留个别名字的历史报错，但会让已撤下的名字继续影响目录，相同形状的未知调用会得到不同首因，违背 [ADR-0346](ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md) 的退役原则。
- **发现未知名立即返回，设计否决。** 可以省去后续分析，却会遮住本阶段已经能定位的实参错误。为提前检查回调而猜测形参类型也会产生错误诊断。
- **统一重排修饰语和子查询分析，待评估。** 可以缩小与 Trino 的次序差异，需要在公共分析入口协调窗口、聚合和子查询的作用域与时机。

## 裁决

1. 对没有可见候选、也没有适用名称诊断的普通调用，沿原 AST 顺序分析当下可求型的实参，每处只分析一次。无直接 lambda 时沿原有实参分析路径。有直接 lambda 时逐个跳过它们，继续检查后续实参。内层调用仍自行分析。
2. 首次失败立即传播原错误、原因和跨度。若当前阶段无实参错误，返回 `FUNCTION_NOT_FOUND`，位置为调用起点。由此，`f(x -> missing_body, missing_col)` 在未知 `f` 下先报告 `missing_col`。调用者不补查占位子查询，也不触发额外回调分析。
3. 修饰语、专用语法、已识别的名字、已选但未安装的重载和函数族的现行诊断沿原流程处理。[ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) 第 5 条中按具体拼写规定普通未知调用顺序的部分由上述规则替代。保留与 Trino 484 一致的原有顺序，逻辑重载选定后检查最多 127 个语法实参，再分析调用内排序。排序键和内部通道不计入实参数。
4. 退役时一次性核对旧输入和残留引用。长期测试覆盖普通未知名、有效调用和真实可见性，撤下仅为旧名服务的登记、推导与断言。

## 接受的妥协（诚实记录）

多错语句可能改报实参错误。失败路径要做相应的实参分析。带修饰语的未知调用仍可能先报函数错误。
若 EXISTS 的内部查询尚未分析，后面的缺列可能先被发现。两种情况都可能与 Trino 的首因不同。

## 何时重新评估

当公共调用分析调整 DISTINCT、FILTER 或窗口的检查顺序，或子查询改为直接返回内部错误时，重新对照两端的首因与位置。
若引入新的延迟实参语法或改变隐藏候选可见性，重新核对可求型范围与函数族诊断的优先级。
