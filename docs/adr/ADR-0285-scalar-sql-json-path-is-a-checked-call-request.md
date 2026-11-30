---
id: ADR-0285
title: "Scalar SQL/JSON path is a checked call request"
domain: [sql-compiler, sql-language]
status: active
supersedes: []
superseded-by: null
date: 2026-11-30
provenance:
  - "design: 7B3F-F11 scalar SQL/JSON path, approved v3"
related:
  - "ADR-0238-self-contained-expression-units-and-explicit-environments.md"
  - "ADR-0239-expression-evaluation-and-host-admission.md"
  - "ADR-0281-argument-demand-preserves-sql-errors.md"
  - "ADR-0282-be-query-memory-is-decided-by-the-original-work.md"
code-anchors:
  - "novarocks/function-contract/src/json_path.rs (JsonPathCall)"
  - "novarocks/sql/src/analyzer/json_syntax.rs (analyze_scalar_path)"
  - "novarocks/expression/src/compiler/json_path.rs (prepare)"
  - "novarocks/expression/src/evaluator/guarded/json_path.rs (evaluate_json_path)"
  - "novarocks/functions/src/json_path/preparation.rs (PreparedJsonPath)"
---

## 问题

FE 和 BE 如何执行相同的 SQL/JSON 路径，同时保留原 SQL 参数的顺序、默认分支和失败语义？

## 裁决

- SQL 将字面路径解析为扁平、有序且受检的节点，并保留原参数槽、输入格式、运算配方、返回类型、包装和失败策略。路径常量沿原表达式常量池保留地址。环境只纳入路径运算实际可能使用的语句时间或时区。
- `JSON_EXISTS`、`JSON_VALUE` 和 `JSON_QUERY` 选择各自的目录身份，共用 Functions 的路径求值。FE 折叠和 BE 安装都校验原请求及运算授权。Native 包按定义保存路径请求，用点仍独立保有原守卫和效果。
- Expression 逐行需求上下文和各个 `PASSING` 参数。上下文 SQL NULL 结束该行。硬格式失败立即停止本行，软格式失败保留原状态并继续需求后续参数。只有实际选择的 `DEFAULT` 分支才执行。空默认的可捕获失败进入 `ON ERROR`，错误默认自身的失败返回原行错误。
- Functions 借读已有原生 JSON，并从原宿主获得转换、路径工作和输出所需的保管。存在与单项结果只需要保留判定所需的终端项，仍须观察后续路径工作与错误。有效负载和保留期可继续经过原 Arrow 和 Native 边界。
- Trino 484 是结果对照。获批的 Unicode 属性例外沿 XML Schema 正负字符类别语义处理。Joni 的词法 token 残留可能反转后续括号字符类中的属性极性，例如 `x+|[\P{Lu}]` 作用于 `a`。 [Unicode 字符类别语义](https://www.w3.org/TR/xmlschema-2/#nt-catEsc)

## 结果

SQL 分析、包安装和原行求值能各自核对所属事实。路径行数据错误可参与 `ON ERROR` 和上层 `TRY`。原生载体损坏、资源拒绝、取消和期限继续由原宿主结算。包修订 53 冻结这项请求和控制合同。
