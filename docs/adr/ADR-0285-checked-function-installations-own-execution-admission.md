---
id: ADR-0285
title: "Checked function installations own execution admission"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0322
    scope: "ScalarV1 registration, support rules and their contribution to the pure digest"
    link: "ADR-0322-author-scalar-functions-through-one-registration.md"
partially-supersedes:
  - id: ADR-0185
    scope: "Production pure function installation evidence, exact overload admission and compatibility material"
    link: "ADR-0185-compiled-packages-are-the-sole-static-plan-path.md"
date: 2026-11-29
provenance:
  - "discussion: 2026-11-29 checked adapter registration and exact SQL admission"
code-anchors:
  - "novarocks/scalar/functions/src/pure_catalogue.rs (EngineFunctionCatalogBuilder::seal_checked_pure)"
  - "novarocks-server/library/src/compiled_composition.rs (seal_pure_catalog)"
  - "novarocks/sql/planner/src/compiler/scalar_presence_catalog.rs (ScalarPresenceCatalog)"
---

## 问题

进程怎样证明一个已选重载确实装入生产执行分派，并让 FE 对该次调用的判断与 BE 的受检准备一致？

## 后续裁决

[ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) 在 S4 取代下文中普通标量的手写安装和支持规则版本。ScalarV1 仍逐重载核对实际安装，已登记的支持规则直接参与准入，不写入独立版本。其他 ABI 的支持版本与聚合状态格式仍按本决策核对。下文保留当时的兼容岛背景，现行节点准入见 [ADR-0295](ADR-0295-admit-native-backends-by-release-version.md)。

## 背景与执行事实

| 作者 | 输入与产出 | 生命周期 |
|---|---|---|
| 函数声明 | 函数、种类、准确重载、签名、应装实现、适用状态格式及明确的仅声明重载 | 原 SQL 目录据此解析名称、选择重载并保留原诊断 |
| 执行适配器 | 同一身份下的受检绑定作者、可调用的效应与准备路由、实际 ABI 与状态格式、稳定的支持规则版本 | 随 builtin 和 Provider 组合签发 |
| Server 封存 | 逐重载核对实际注册与应装声明，发布不可变分派、摘要和诊断 | 每个进程在 FE 或 BE 开始服务前完成 |
| FE 与 BE | FE 消费原语义作者定稿的调用形态并借用封存作准入、效应和已有准备。BE 在原 Task 作用域准备冻结选择 | 第一次绑定和物理发射各核对当时已确定的事实 |

聚合状态格式描述准备与状态解释实际消费的 bytes 和类型。物理阶段以及原 ORDER 通道和状态解释由聚合计划及 `AggregateCallContract` 核对。准备阶段维护动态精度、数据错误和运行资源的原有作者。

## 考虑过的选项

1. **按元数据目录派生安装清单。设计否决。** 该方式可枚举定义，安装漏接时却可能得到一致的两份声明。它无法验证生产分派。
2. **每次 FE 静态准入都构造 BE 配方。设计否决。** 配方生成需要物理调用和原执行作用域。把它提前到语义绑定会改变资源和错误的所属阶段。
3. **实际注册与执行复用原选择规则。采用。** 适配器提供有界且可受编译控制的静态判断。实际准备继续生成配方并核对冻结调用。

## 裁决

1. **注册与应装对账。** 封存逐项核对函数、种类、重载、实现、ABI 和适用状态格式。应装记录缺失、重复、额外或失配时，Server 在服务开启前返回准确身份。明确的整定义排除和仅声明重载各保留原作者。
2. **原选择准入。** SQL 保留原重载与原类型转换。绑定期借用该条目的已确定事实，Describe 由参数来源保留待定型 UNKNOWN，语义形态和物理形态逐步齐全后再核对。完整聚合使用实际 DISTINCT、函数内排序、阶段和状态。已知能力缺口沿具名类型化拒绝，控制、数据和非法冻结输入沿原合同。
3. **同一执行作者。** FE 的静态效应与原 fresh preparation、BE 带 creator 的冻结准备均借同一已封存条目。缺少可用的静态效应证明时，优化器保守处理。静态支持检查借类型结构并消费原编译控制，配方和状态仍由准备方生成。
4. **兼容身份。** 支持规则改变准入语义时，由适配器更新实际条目的稳定版本。规范编码将该版本与准确 ABI、状态格式及实现身份一起纳入 pure 摘要，经现有 Native compatibility material 进入精确兼容岛。组合顺序与诊断文字不参加规范编码。

## 接受的妥协（诚实记录）

生产启动会明确拒绝不完整安装。已核对的仅声明重载仍可参与重载选择并给出具名拒绝，已排除定义由 `--build-info` 列出。Provider 的整份贡献同时缺失时，负责启用该 Provider 的组合还需独立验证原交接。兼容岛沿用完整二进制集合切换的部署约束，函数支持增量也可能形成新岛。

## 何时重新评估

- 引入独立部署的函数贡献时，先给 Provider 启用与完整贡献建立明确的组合依赖，再扩展启动对账。
- 引入新的调用生命周期、状态格式或带结构域的类型时，核对其注册、准入和受检准备规则是否仍能共用。
- 需要跨安装集合同时部署时，先按 ADR-0124 重审精确兼容边界和升级协议。

排查从真实 FE、BE 各自的 `--build-info` 开始，核对安装或排除身份、支持规则版本与 pure 摘要，再核对启动日志的 NativeCompatibilityId。功能验收仍以真正的分布式装配和结果为准。
