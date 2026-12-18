---
id: ADR-0322
title: "Author scalar functions through one registration"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0348
    scope: "Rule 5 only, diagnostic order for ordinary unknown calls. Keep family diagnostics, overload selection, argument count and ordering."
    link: "ADR-0348-analyze-ordinary-arguments-before-reporting-unknown-functions.md"
partially-supersedes:
  - id: ADR-0285
    scope: "Source of authored builtin declarations and checked implementations, ScalarV1 support rules and digest"
    link: "ADR-0285-checked-function-installations-own-execution-admission.md"
date: 2026-12-11
provenance:
  - "FAL-01 scalar function authoring design, revision 8"
  - "FAL-07 batch kernels and scalar catalogue design, revision 11"
  - "discussion: 2026-12-17 builtin registration, name resolution and aggregate identity"
code-anchors:
  - "novarocks/scalar/functions/src/authoring/protocol.rs"
  - "novarocks/scalar/aggregate-functions/src/registration.rs"
  - "novarocks/scalar/mv-functions/src/aggregate.rs"
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs"
  - "novarocks/scalar/functions/src/authoring/batch.rs"
  - "novarocks/scalar/functions/src/pure_catalogue.rs"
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

## S4 补充裁决

1. ScalarV1 只由框架将逐行体或整批算法装入目录。整批算法声明状态、广播与结果复用条件，由框架准备调用、创建独立实例并核对资源。整次调用的数据错误与逐行错误分开声明。优化器沿原调用和子项的效应判断表达式能否移动。IN 与 NULLIF 仍按控制协议准备。
2. 重载声明函数依赖，列出目标身份、种类、可选重载与原请求的实参投影。框架在本次受检封存中绑定、复核与准入，按声明顺序交给算法实际安装身份和已验证绑定。MV 据此构造维护契约并核对自身需要的聚合格式。重新登记复制来的定义后，只有新目录的受检封存能够授予这项能力。
3. 第 5 条中独立支持版本的要求仅保留给其他 ABI。普通标量的实际安装仍按函数、重载、实现和 ABI 对账，调用时检查选定重载的支持条件。改变标量准入规则本身无需改变 pure 摘要。仅声明条目不能准备执行。节点准入沿 [ADR-0295](ADR-0295-admit-native-backends-by-release-version.md) 核对发布版本。
4. S4 覆盖全部普通标量与后端组件的目录依赖。普通 array_sort 与比较器重载共享声明，比较器仍走高阶协议。控制、高阶、聚合等协议、其余中央词汇和 FE、MV 对完整目录的依赖由 FAL-08 继续处理。

## 兼容性

重载身份是冻结调用的不透明键。身份变化使依赖该键的已有聚合 MV 在刷新时以 BindingInvalidated 失效，这些 MV 需要重建。这五个试点名字的重载按新派生身份发布。FE 与 BE 按同一发布版本消费同一冻结词汇。

## S5 补充裁决

### 背景与执行事实

同一个名字可能对应多个重载、不同调用协议和不同展示行。例如单参 `min(x)` 可以分阶段合并，`min(x, n)` 不能据此取得同样的资格。`count(*)` 和 `count(x)` 则共用一个重载，只有完整绑定能区分这两次调用。

| 需要判断的事实 | 依据 |
|---|---|
| 名字能否用于当前调用 | SQL 从语句目录查询种类、可见性和原实参。隐藏标量可供诊断探测。纯名字诊断没有候选。 |
| 公开展示 | 每个重载显式提供零到多行展示，公开确定性可以单独声明。优化器仍取真实效应。 |
| 调用能否执行 | 先按原签名选型，再由当前封存核对安装与调用条件。仅声明的重载和因缺实现被排除的定义保留原拒绝。 |
| 聚合能否拆分或维护 | 已选重载提供语义及状态契约，SQL 再逐项检查实参、精度、排序、DISTINCT 和计划结构。 |

### 登记与消费规则

1. **协议归属。** `register_overloads` 让每个作者按声明次序把签名、效应、可见展示、实现和变体放在一起，框架从规范签名派生重载键。控制协议按需取实参。正则调用先求源值和模式，再按需取后项，字符串族负责模式和匹配算法。集合族登记高阶调用及 UNNEST，窗口族登记专用窗口。普通聚合与窗口共用一个实现时只登记 `AggregateWindowV1`。隐藏维护函数由 MV 族登记。
2. **语句目录。** 生产中由 Server 组装函数包。SQL、优化和 MV 消费本语句的目录。系统族登记 `current_groups()`，元数据和受检视图传递同一声明，值来自当前调用者，会话函数无需 BE 内核。普通标量与高阶重载可同名，调用协议随选定重载保留。
3. **依赖与安装。** 内部 DISTINCT 目标和维护操作显式声明依赖。元数据选型按目标及原请求核对完整绑定。准备执行还需在本次受检封存内取得实际安装。相同身份和 ABI 不能证明实现来自该声明。受检安装和排除仍遵循 [ADR-0285](ADR-0285-checked-function-installations-own-execution-admission.md)。
4. **身份与状态。** 消费者按原字节传递重载键，作者按登记键取回变体。函数、重载和状态格式保留非空及各自的字符约束。Trino 484 的函数身份、现有计划包和 MV 编码都不要求 1024 字节上限。统计写入、局部编译和 MV 发布都保留完整身份。MV 分别保存所选重载和完整调用签名，状态解释来自原绑定。
5. **语法与诊断。** 一元负号、空值判断和特殊语法由 SQL 解释。普通调用名 `negative`、`is_null`、`is_not_null`、`isnull`、`isnotnull`、`nvl`、`to_unix_timestamp`、`to_json` 在实参分析成功后报 `FUNCTION_NOT_FOUND`。其他名字的诊断由相应族单独登记。沿 Trino 484 的普通调用次序，逻辑重载选定后检查最多 127 个语法实参，再分析调用内排序。排序键和内部通道不占实参数，追加通道时复核原选择。

按身份文本推断能力属于设计否决。同名变体会有不同阶段约束，重载键内还可能含类型参数的逗号。按展示行构造候选同样属于设计否决，会丢失可调用的特化或引入重复候选。

## 接受的妥协（诚实记录）

派生身份会改变目录摘要及含键的诊断。保留单一读法使旧键无法别名到新登记。升级时，依赖变化身份的聚合 MV 应在旧版删除并在新版重建。该取舍避免将未知的历史绑定解释成当前状态格式。分开登记与安装也意味着能完成选型的重载可能无法执行，调用者须保留相应的能力错误。

## 何时重新评估

若需要跨版本读取聚合状态或允许 FE 与 BE 使用不同版本的函数定义，先定义带版本的兼容和迁移规则。若新增调用协议改变实参求值顺序，或一个重载需要多种可独立选择的实现，重新评估声明和受检安装的对应关系。
