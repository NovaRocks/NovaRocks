---
id: ADR-0331
title: "Separate byte layout admission, row demand and materialization"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0433
    scope: "Rule 2 only where every batch rechecks the shape and required constraints of already bound arguments. Checking strict positions per overload remains active."
    link: "ADR-0433-validate-values-at-input-and-constraint-boundaries.md"
date: 2026-12-15
provenance:
  - "discussion: 2026-12-12 string and binary function authoring, selected rows and nested layouts"
code-anchors:
  - "novarocks/scalar/functions/src/authoring/registration.rs (admit_selected_profile_observed)"
  - "novarocks/scalar/functions/src/authoring/row/runtime.rs (StrictInputs, evaluate_observed)"
  - "novarocks/scalar/functions/src/authoring/row/bytes.rs (PayloadPlan)"
  - "novarocks/scalar/string-functions/src/concat.rs (Separated)"
  - "novarocks/scalar/functions/src/builtin/array_concat_owner.rs (Operation)"
  - "novarocks/scalar/expression/src/evaluator/dictionary_cache.rs (DictionaryCache)"
---

## 问题

一个标量重载如何在不同的字节布局、严格 NULL 和重复字典键下，既按实际需求交付结果与行错误，又按实际输出判断容量？

## 背景与执行事实

一个 SQL 域可以有多种 Arrow 表示。例如扫描隐藏列和普通列可能分别交付 Utf8 和 Utf8View。一个可空列表还包含独立的元素空性。单看首列或输出的 SQL 名字无法决定读法。ADR-0284 规定普通输出的布局，ADR-0322 规定每个重载的登记方式。二者在已选调用处汇合。

| 阶段 | 依据 | 职责 |
|---|---|---|
| 定型和封存 | 原始实参、共同类型与已选重载 | 明确转换，冻结每个端口及结果，按原键核验 |
| 调用 | 已交付的选行和各位置的效应 | 检查契约、严格位置和行体需求，按选中序号报告错误 |
| 写出 | 目标载体、成功值和真实别名 | 检查单值与累计边界，按实际存储归还预算 |
| 字典 | 使用点、输入来源、守护条件和准备能力 | 按需计算，展开时恢复本批次的顺序与错误 |

## 考虑过的选项

- **让函数自行选择输入和结果布局，设计否决。** 省去显式转换，却会使同一冻结声明受实参顺序影响，尤其容易在嵌套列表里遗失子字段约束。
- **所有布局都先扫两遍，成本否决。** 提前得到总长度便于偏移写出。View 可逐行提交，强制预扫会重复字符遍历和解码。
- **对可能报行错的函数一律关闭复用，设计否决。** 这无法阻止折叠阶段提前交付错误，还丢掉了重复键的计算收益。需要区分可重放的行错误与依赖输入的整次调用失败。
- **把正则编译当作类型化转换，待评估。** 这有机会缩小专用控制路径，但仍需表达源值为 NULL、非法模式与后续参数的先后顺序。

## 裁决

1. **原键准入。** 先决定 SQL 域和拓宽规则，再为普通字符和变长二进制递归选择 View。共同列表宽度在任一侧为 LargeList 时取 LargeList。直接输入可保留声明允许且读器支持的原布局。需要转换时显式产生目标值，再按同一重载核验实参、结果和操作能力。布局转换不能授权跨域或窄化。
2. **严格位置先行。** 每批绑定读器。检查已交付实参的形态和 required 约束后，按重载检查严格位置。普通拼接全部严格，带分隔符的普通变参只对分隔符严格，数组形式对两个根严格。只有选中的非空行进入行体。正则延续有序控制，先看源值，再编译所需模式，再求值后项。
3. **仅计成功值。** 偏移写出可按成功总长预留，预检中的错误和 NULL 不再进入写出。View 按行提交，失败撤回当前行。拼接沿用 Trino 单行 1 MiB 语义，计入实际写出的分隔符。这个限制只属于对应拼接运算。合法输入超出目标表示时保留表示失败，宿主拒绝或中断沿原调用传播。
4. **复用与广播分别证明。** 无语义状态、无跨行依赖、无输入相关整次数据失败的实现可以声明行复用。可捕获的输入错误随实际选行交付。字典展开须按真实重复量检查布局，保留字典时按实际构造的底数组检查。每个位置能否接受标量广播仍单独声明。

## 接受的妥协（诚实记录）

偏移预检可能使成功行多扫一遍。数组拼接继续使用整批工厂，普通变参与数组形式共享拼接算法，分别保留读器和准备逻辑。规范化嵌套值会带来必要的拷贝。字典保留和展开占用不同的实际存储，内存紧张时可能在不同位置受到拒绝。

## 何时重新评估

- 如果测量显示 View 逐行扩容的成本超过二次读取，按真实长值、错误率和字典分布重新比较预扫策略。
- 当控制协议能在原使用点表达模式编译并保持错误次序时，重新评估正则转换。数组行接口能处理完整的子布局和表示失败后，再评估整批工厂。
- 如果新增的实现会观察跨行状态或产生输入相关的整次数据失败，重新审查该重载的复用与各位置广播资格。
