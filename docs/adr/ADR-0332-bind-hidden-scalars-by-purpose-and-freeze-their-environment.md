---
id: ADR-0332
title: "Bind hidden scalars by purpose and freeze their environment"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0256
    scope: "DATE result overflow is a numeric row error"
    link: "ADR-0256-temporal-calls-freeze-overloads-and-selected-row-effects.md"
date: 2026-12-15
provenance:
  - "discussion: 2026-12-15, typed conversion purposes, temporal syntax and JSON scalar declarations"
code-anchors:
  - "novarocks/scalar/functions/src/authoring/exact.rs (ExactPattern)"
  - "novarocks/scalar/functions/src/value_conversion/pattern.rs (Conversion)"
  - "novarocks/scalar/functions/src/date_shift.rs (ShiftError)"
  - "novarocks/scalar/temporal-functions/src/context.rs (contribute)"
  - "novarocks/scalar/json-functions/src/lib.rs (JsonFunctions)"
---

## 问题

普通重载、受信语法和内部转换如何共用函数登记，同时保留各自的授权范围、环境和失败语义？

## 背景与执行事实

[ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) 规定了每个重载的单次登记。一个函数的公开签名可以解释普通重载，内部用途还需要知道谁选择目标，以及哪些值可以改变。例如同一列从 TIMESTAMP(6) 扩大到 TIMESTAMP(9) 时，普通转换与 TRY_CAST 的源和目标可能完全一致。

| 入口 | 选定依据 | 冻结的约束 |
|---|---|---|
| 普通时间函数 | 真实候选按声明顺序参与 Trino 重载选择 | 按胜出的形参发射转换。普通 `at_timezone` 可把 HOUR 扩成 DAY TO SECOND |
| 时钟和 AT 语法 | `ExactPattern::Syntax` 固定语法用途 | 保留精度和区间限定符。无时区输入先按语句环境转成带时区值 |
| 内部值转换 | `ExactPattern::Conversion` 核对完整的源、目标与模式 | 17 种用途可自动匹配。三种 TRY、数组共同转换、嵌套时间写入和运算符十进制转换仅由指定入口选择 |
| JSON 标量与构造 | `JsonFunctions` 登记普通签名和隐藏构造器，SQL 语法保留分组实参 | JSON 的名义类型独立于 LargeBinary 载体。路径调用保留独立的调用协议 |

## 考虑过的选项

- **从载体推断转换，设计否决。** 可以复用同宽读写体，但 BIGINT、TIME 与部分区间都可能用 Int64 表示。仅检查宽度会把无关的逻辑域授权给整数转换。
- **按普通函数名重选全部调用，设计否决。** 统一了查找方式，却允许同名定义接管语法，也无法区分同一对源目标上的普通转换和 TRY。
- **将精确用途与普通签名作为两种登记模式，采用。** 框架共用冲突检查、效应声明和受检安装。普通调用可按形参转换，隐藏用途按类型关系核准原请求。

## 裁决

1. **授权与执行分开。** 语法先验证字段和限定符。EXTRACT 只在受信的内建身份内选择。精确转换验证逻辑类型、可空性和布局。重放核对原重载。谓词提取只有在原身份、完整源目标与无损扩大同时成立时才能越过时间转换。
2. **按重载冻结环境。** FE 以同一语句开始时刻和时区绑定各调用。时钟取两项，单参数 `from_unixtime` 只取时区。BE 按同一包准备，不从进程时钟补值。
3. **按输出契约执行。** 普通变长文本和二进制结果默认使用 View，显式偏移目标按声明写出。输入布局不决定结果布局。严格 NULL、行错误和输出撤回由原行适配器处理。整值借用按字节长度计量，解析前后均保留控制拒绝。
4. **数值越界可捕获。** 日历运算成功后日序超出 Date32，或 DATE 转无时区时间戳的午夜微秒乘法溢出，都交付 `NUMERIC_OUT_OF_RANGE`。外层 TRY 沿原捕获表处理。无效单位、文本解析失败、未知 epoch 时区及控制失败各保留原分类。本条仅替代 [ADR-0256](ADR-0256-temporal-calls-freeze-overloads-and-selected-row-effects.md) 中 DATE 结果越界的独立原因。

## 接受的妥协（诚实记录）

Trino 484 在部分 DATE 越界写出时报告内部错误，TRY 也无法捕获。NovaRocks 在每次产生 Date32 时检查范围，把输入决定的越界报告为 `NUMERIC_VALUE_OUT_OF_RANGE` 用户错误。这样同一列上的常量和运行时结果可以采用相同的错误处理，极端日期的嵌套表达式仍可能与 Trino 不同。

派生重载身份会变更，FE 和 BE 需要使用同一版本。旧键没有翻译路径，依赖旧键的物化视图沿原绑定失效规则处理。结构转换保留整批实现，普通 CAST 和 SQL/JSON 路径继续使用各自的控制协议。

## 何时重新评估

- 日期载体或 Trino 语义基线改变时，重新测量极端日期、显式和隐式转换以及 TRY 的差异。
- 引入可扩展的内部语法或跨版本执行包时，重新审查用途集合的归属、身份稳定性和环境传递规则。
