---
id: ADR-0357
title: "Separate call arity, scalar demand and relational probe inputs"
domain: [sql-compiler, join-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - "ADR-0255: decision 5, outer scalar guards on extracted composite membership probes only"
  - "ADR-0288: decision 1, outer scalar guards on extracted JSON membership probes only"
date: 2026-12-20
provenance:
  - "discussion: 2026-12-19 Trino 484 membership probes and scalar argument demand"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (check_argument_count)"
  - "novarocks/sql/planner/src/analyzer/subquery_rewrite.rs (MarkRewrite)"
  - "novarocks/scalar/expression/src/evaluator/guarded.rs (attach_coalesce)"
---

## 问题

当 SQL 实参、执行通道和实际要读的值数量不同，谁决定调用是否合法、哪些行参加计算以及错误由谁处理？

## 背景与执行事实

| 阶段 | 认定的事实 | 例子 |
|---|---|---|
| SQL 分析 | 原语法节点与所选重载 | 普通函数沿用 Trino 的 127 个实参限制。COALESCE 是独立语法。 |
| 绑定与编译 | 有序定义、逻辑实参数、各通道类型与位置 | `array_agg(v ORDER BY k, t)` 有一个逻辑实参和三个输入通道。SQL/JSON 的默认值排在上下文和命名输入之后。 |
| 关系执行 | 到达该算子的实际输入 | 子查询成员判断可以先投影探测值，连接产生可空布尔列，再由外层表达式读取。 |
| 标量求值 | 使用点控制和当前行集 | COALESCE 后项只处理前项仍为空且未失败的行。列表 IN 的探测和候选仍在标量内。 |

把每个先行分支重新投影到连接之前，会复制表达式和条件，还可能在上层 TRY 之外执行用户写的表达式。
把所有执行通道按一个固定数字截断，则连一个逻辑实参的调用也可能在核对排序末键前失败。

## 考虑过的选项

- **采用分层判断。** 普通调用按语法检查。静态定义按真实签名保存。连接与标量各按实际输入执行。
  这与 Trino 484 中子查询探测可能先于外层 IF 和 TRY 报错、普通列表仍可短路的行为一致。
- **设计否决，统一单次调用上限。** 它易于检查，却混淆语法实参和编译通道，也约束不了整包的总工作量。
- **设计否决，复制外层条件保护探测。** 它可以少解析部分探测值，但会改变易变表达式的次数、出错位置和捕获范围。
- **成本否决，按标量分支分别调度子关系。** 若要求分支级关系惰性，必须处理行身份、重组、分布式调度及错误次序。当前没有这种产品要求。

## 裁决

1. **按原语法计数。** 普通调用在实参分析和重载选择成功后检查 127 项，再处理调用内排序。保留更早的名称、类型和签名错误。内部逐项核对位置、类型、阶段和结果列，保留整数表示、累计展开、计划包、内存与取消约束。
2. **按定义绑定，按使用求值。** 即使特化为 NoArguments 也保留父调用、全部定义和原诊断。只需类型的标记保留可空布尔和原非常量请求，不产生探测。不得借物理层未读的槽位推导 SQL 常量。MV 沿原语句记录实际字段用途。
3. **按关系输入探测。** 只替代 [ADR-0255](ADR-0255-collection-calls-and-relational-sequence.md) 第 5 条和 [ADR-0288](ADR-0288-json-relations-use-canonical-keys-and-original-representatives.md) 第 1 条中由外层条件保护已提取探测的部分。保留原准入、复合普通等值、JSON 规范键、分组代表和三值语义。标记替换只动原布尔位置。真正先过滤掉的行不参加探测。
4. **按当前行集归还结果。** 保留探测内部和外层各自的 CASE、TRY、列表及聚合 FILTER 规则。后项按剩余行读取，按原行返回结果与错误。命中后只保留结果需要的数据或引用，及时释放其余来源。

## 接受的妥协（诚实记录）

即使外层只取第一个非空值，连接也可能已经计算后项里的探测。额外计算可能使整个语句失败。
扩大合法请求范围后，宽表达式仍可能耗尽真实资源。逐项收缩行集无法消除逐行直到末项才命中的计算量，
稀疏命中还可能产生复制开销。

## 何时重新评估

若兼容目标明确要求分支级关系惰性，或实测无效探测成为主要开销，再比较分支调度的收益与重组成本。
若宽请求出现可复现的内存峰值或取消延迟，先定位具体通道、累计规模和存活引用，再决定是否调整表示或预算。
