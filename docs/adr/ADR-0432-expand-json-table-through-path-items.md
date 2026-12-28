---
id: ADR-0432
title: "Expand JSON_TABLE through path items"
domain: [sql-language]
status: active
supersedes: []
superseded-by: null
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-08 JSON_TABLE root path and column evaluation"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/json_table.rs (analyze_json_table)"
  - "novarocks/sql/planner/src/analysis/mod.rs (ComputedUnnest)"
  - "novarocks/sql/planner/src/planner/logical/build/relation.rs (plan_unnest)"
  - "novarocks/scalar/functions/src/json_path/output.rs (serialize_path_items)"
  - "novarocks/scalar/functions/src/json_path/materialize.rs (materialize_items)"
---

## 问题

`JSON_TABLE` 把一份文档展开成多行，每列再从该行的 JSON 项取值。路径求值、按页展开和逐列的缺值、错误处理分别由谁负责？

## 背景与执行事实

| 承担者 | 持有的事实 |
| --- | --- |
| `__json_path_items` | 根路径选中的全部项，按路径顺序写成 `ARRAY(JSON)`。文档为 SQL NULL 时返回 NULL |
| `UNNEST` 宿主 | 展开长度、分页、序号和左连接补行，见 ADR-0431 |
| 展开之上的 Project | 值列为 `JSON_VALUE`，格式化列为 `JSON_QUERY`，输入都是该行的项 |

每个项按值编码保留类型。经 `PASSING` 传入的 DATE 在列路径中仍是日期，不会先变成文本。

Trino 484 以专用的 `json_table` 表函数执行，规划器生成处理计划，算子逐行推进各路径。分析规则、列名和错误分类以它为准。

## 考虑过的选项

- **专用的 JSON_TABLE 物理节点，成本否决。** 可以边求路径边产出行，不需要保存全部项。代价是在规划、编解码、降级和执行中重复已有的分页、序号、补行和行错误处理。
- **把列计算放进表函数，设计否决。** 列的默认值可以引用左侧关系，也有各自的 ON EMPTY 和 ON ERROR。放进表函数就要在其中再实现一遍标量调用的求值顺序与错误作用域。
- **改写为 JSON_QUERY 加包装再拆数组，设计否决。** 序列化会丢失 `PASSING` 值的类型，也无法区分零项与错误。
- **路径项标量接 UNNEST，采用。** 只新增一种路径结果，其余沿用已有调用。

## 裁决

1. **一次根路径调用产生全部项。** 路径错误按 `EMPTY ON ERROR` 或 `ERROR ON ERROR` 处理，缺省为前者。该选项同时决定各列省略 ON ERROR 时的行为，列上写明的子句优先。
2. **展开只看项的数量。** JSON null 是一项，产生一行。零项和 NULL 文档不产生行，左连接按 ADR-0431 补一行。
3. **列在展开之后计算。** 补出的行没有项，各列直接为 NULL，不采用 ON EMPTY 默认值。列省略路径时，按规范化后的列名取成员。
4. **连接条件只接受 ON TRUE。** RIGHT 和 FULL 连接不能引用左侧，引用时报 `INVALID_COLUMN_REFERENCE`。没有左侧引用时，RIGHT 等同于 INNER，FULL 等同于 LEFT。
5. **未支持的子句在分析时拒绝。** `NESTED PATH` 和 `PLAN` 返回 `NOT_SUPPORTED`，位置指向该子句。ADR-0241 所举的 `JSON_TABLE` 例子由此只适用于这两个子句。

## 接受的妥协（诚实记录）

一份文档的全部项在展开前同时保留，并复制一次编码。它们计入原 Task 的内存，路径求值本身在此前也会保存同一组项。

列是普通投影，上层没有读取的列会被裁剪。`SELECT count(*)` 不会触发某列的 `ERROR ON ERROR`，而 Trino 484 会报错。这与本引擎对未读取表达式的一贯处理相同，读取该列时结果一致。

## 何时重新评估

- 若单份文档的项占用成为内存瓶颈，比较逐段求路径与一次编码的开销。
- 支持嵌套列和处理计划时，由同一标量返回嵌套项，再决定组合各分支的展开内核。
