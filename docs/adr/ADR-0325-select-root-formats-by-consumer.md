---
id: ADR-0325
title: "Select root formats by consumer and validate result domains per field"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0217
    scope: "Only the references to retaining Scalar as an internal output in the background and option 5. Trino presentation, counts and typed artifacts remain active."
    link: "ADR-0217-sole-trino-entry-and-application-owned-completion.md"
  - id: ADR-0273
    scope: "Only the InternalScalar JSON receiver in decision 2. Functions, constants, Exchange and client presentation remain active."
    link: "ADR-0273-native-json-values-and-binary-membership-keys.md"
date: 2026-12-12
provenance:
  - "discussion: 2026-12-12 root output formats and physical result declarations"
code-anchors:
  - "novarocks/result/types/src/root.rs (FrozenRootOutput)"
  - "novarocks/execution/physical-plan/src/plan.rs (ResultValueDomain)"
  - "novarocks/execution/physical-plan/src/validation/graph.rs (validate_result_port_fields)"
---

## 问题

根片段如何选择交付格式？多种 SQL 类型共用一种存储布局时，谁负责核对结果列的逻辑身份？

## 背景与执行事实

`RootOutputContract` 冻结整条结果流的消费用途。`ResultPort` 按输出顺序保存各列的值身份、名字、别名、类型和结果域。查询只返回一列时，仍需这两类信息。例如客户端读取一列 JSON，需要 Trino 呈现声明，也需要区分同样使用 `LargeBinary` 的 VARIANT。

| 用途 | 数据与计数的解释者 |
|---|---|
| `ClientRows` | BE 按显式 TrinoJson 声明编码，FE 按客户端行边界核对交付 |
| `CountOnly` | 原语句读取 End 中的行数 |
| `InternalFacts` | 统计、写入提交和删除核验各自解释领域记录并检查结束条件 |

删除核验的一条记录包含三个计数和一个指纹。通用 relay 核对序号与确认进度，该段在 relay 的行数为零。领域消费者解码唯一的 40 字节回执，并要求 End 表示一行。

## 考虑过的选项

- **按列数预生成单值协议（设计否决）。** 便于单独编码一个值，但单列无法证明有单值消费者，也无法证明行数。原用户变量入口退役后，普通查询仍会为这份额外声明分配、编码和校验。
- **按存储布局推导结果域（设计否决）。** 可以省去一项比对，但会把 JSON 与 VARIANT 的矛盾声明当作合法输入。
- **按消费者选择格式，逐列核对声明（采纳）。** 共享顶层映射，保持嵌套类型和领域记录的独立检查。

## 裁决

1. **用途决定格式。** 只为有实际读者的用途冻结编码。客户端沿用显式呈现，内部记录由对应领域编解码。会话属性常量仍在 FE 求值。
2. **逐列核对身份。** SQL 根据原声明生成结果域。计划和片段包用 `ResultValueDomain::from_logical_type` 对照独立传输的域和最终逻辑类型，矛盾时拒绝。容器顶层为 Plain，子项由完整类型与渲染声明检查。继续核对顺序、空性、存储和值身份。
3. **退役保留编号和名字。** Internal 域 1 与两个消息各自的 `scalar_schema` 字段 4 永久预留。原始计划包按消息拒绝退役字段。仅出现未知域值时由用途解码器报告协议错误。按发布版本整组部署，不提供旧格式解码。
4. **按保留的结构计量。** 去掉单值树及其专属投影请求，保留客户端渲染、通用投影和实际载荷的预算与背压。

## 接受的妥协（诚实记录）

旧单列查询即使交付给客户端，计划包也可能携带退役字段，不能跨版本继续执行。交付依赖同版本 FE 和 BE。减少预算请求可能改变临界输入的准入结果，实际内存收益需另行测量。

## 何时重新评估

引入需要区分无行与单个 NULL 的真实内部消费者时，先评估普通结果流能否满足其类型和基数契约。若支持持久化计划或混合版本滚动升级，须重新定义旧包的读取期限和版本协商规则。
