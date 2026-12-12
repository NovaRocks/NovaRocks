---
id: ADR-0322
title: "Author scalar functions through one registration"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0285
    scope: "Source of authored builtin declarations and checked implementations"
    link: "ADR-0285-checked-function-installations-own-execution-admission.md"
date: 2026-12-11
provenance:
  - "FAL-01 scalar function authoring design, revision 8"
code-anchors:
  - "novarocks/scalar/functions/src/authoring.rs"
  - "novarocks/scalar/functions/src/overload_selection.rs"
  - "novarocks/scalar/builtin-functions/src/lib.rs"
  - "novarocks-server/library/src/compiled_composition.rs"
---

## 问题

一个 builtin 函数的签名、效应和实际实现分布在中央表、处置表和实现作者中。怎样让同一个作者一次声明完整调用事实，同时复用 FE、BE 的绑定和封存协议？

## 考虑过的选项

- 保留中央表与按名字分派。新增一个重载仍需跨多个位置核对声明与执行，族 crate 也会继续耦合存量模块。
- 用批注册顺序直接挑选第一个适用重载。会改变 Trino 的特异性和歧义行为。
- 让作者提交有序的签名、效应和实现，由框架合并并按 Trino 的规则选择。采用。

## 裁决

1. 每个重载通过同一次登记提供签名、效应、实现身份和可调用实现。行作者提供类型化的逐行计算。框架读取选中实参，处理 NULL、行错误与输出事务，并按既有控制和内存协议交付结果。需要整个选集或已有专用算子的作者提供整批工厂。
2. 组装包在 builtin 函数包内按规范名合并部分定义，共享原声明。函数级事实不一致或规范签名重复时报告两方。框架派生函数和重载身份，并由种类及严格 NULL 位置推出 UNKNOWN 事实。Provider 函数包继续提交完整定义。
3. Exact、Generic、Coercion 和 UNKNOWN 平局沿 Trino 采用。候选顺序取函数包顺序及包内作者顺序。互相适用时后面的候选胜出，改变同名候选相对顺序须评审并对照绑定结果。
4. 族 crate 只消费框架与共享值层的公开接口。类型的值语义随共用条目下移。跨族算法进入函数体侧的公共 crate。其他作者随各自燃尽任务迁出。
5. Server 继续核对实际受检安装、支持版本和功能声明，并在原编译包准备路径验证准确的绑定、效应及来源。

## 兼容性

重载身份是冻结调用的不透明键。身份变化使依赖该键的已有聚合 MV 在刷新时以 BindingInvalidated 失效，这些 MV 需要重建。这五个试点名字的重载按新派生身份发布。FE 与 BE 按同一发布版本消费同一冻结词汇。
