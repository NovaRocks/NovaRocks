---
id: ADR-0284
title: "Freeze ordinary byte values as views"
domain: [low-cardinality, provider-spi]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0247, ADR-0248]
date: 2026-11-30
provenance:
  - "discussion: 2026-11-29 ordinary byte views and execution cutover"
related:
  - "ADR-0195-public-value-access-and-construction.md"
  - "ADR-0267-mv-publishes-bound-source-and-storage-facts.md"
  - "ADR-0281-argument-demand-preserves-sql-errors.md"
code-anchors:
  - "novarocks/type-contract/src/value_layout.rs (ValueLayout::ordinary_execution_layout)"
  - "novarocks/value-arrays/src/compact/joint.rs (CompactViewLeaves)"
  - "novarocks/execution/src/runtime/exchange/online_unit.rs (prepare_recipe)"
  - "novarocks/connector/iceberg/src/typed_read/output.rs (OutputCursor)"
---

## 问题

普通字符串与变长二进制的执行布局由谁决定，跨算子、网络和存储时如何保留准确的值及存储责任？

## 背景与执行事实

| 边界 | 责任 |
| --- | --- |
| FE 声明与计划 | Type Contract 从普通字节逻辑域与已确定的容器形状派生布局。FE 在定型、常量及计划端口中冻结结果。 |
| Iceberg | 物理 reader 从 footer 派生解码表示。Provider 从准确字段、可达行和操作用途决定扫描输出、维护读取及写入声明。 |
| BE 与 Root | BE 按实际端口校验载体和原行需求。Root 按原许可检查交付批实际持有的存储。 |
| 跨 BE | 在线单元按顶层字段标记实际表示。每个单元拥有接收所需的字典和正文。 |

## 考虑过的选项

1. **规范 view 与消费者在同一次切换交付。采用。** 普通值作者共同冻结一种布局，借用和复制由实际持有者决定。切换前须覆盖从扫描、常量和系统关系到 Root 与存储的真实路径。
2. **扫描发布 view，通过表示投影继续接旧消费者。成本否决。** 可逐个迁移消费者，但普通查询会持续承担投影、展开和两套布局的验证成本。
3. **由语句设置或接收端选择普通布局。设计否决。** 相同冻结端口会承载不同的隐式物理合同，削弱包校验、来源责任和 FE/BE 兼容边界。

## 裁决

1. **按完整声明派生。** 普通字符与普通变长二进制分别使用 `Utf8View` 与 `BinaryView`，在受支持的嵌套容器内递归保留原字段与容器约束。Fixed、JSON、Variant、UUID 和内部状态遵循各自的准确声明。接收端按已冻结布局校验。
2. **保留格式作者。** Provider 保持表字段 ID、物理维护读和 writer 的外部格式合同。显式 Iceberg 顶层字符串字典策略仍由原入口授权，字典值按既有 `D(L)` 选择。默认普通扫描直接交付规范布局。本条替代 ADR-0247 的开发布局选择与默认 offsets，以及 ADR-0248 的扫描上方表示投影。
3. **由原持有者约束留存。** 可借用的流式批沿原来源续接。跨批留存和物化在原所有者处按可达区间及实际来源容量决定借用或压紧。复制只纳入可达正文，可合并紧凑区间，修改前后实际并存由原资源范围承担。
4. **单元自包含。** 可保留的顶层字符串字典在发送前裁剪并重映射。嵌套字典在发送端按选中行展开为准确的平铺布局。接收方依据单元声明重建。混合不兼容布局的 FE/BE 由 Native 兼容身份提前拒绝。
5. **持久事实沿原领域生成。** MV 的定义、输出语义、目标绑定及状态格式保持各自的持久判据。执行布局的变化本身保持这些事实的规范字节。

## 接受的妥协（诚实记录）

- 借用可以延长原分配寿命，压紧会在旧批与新批并存时占用资源。流式借用保留其直接交付的收益，存量行放大由具体留存边界约束。
- 顶层字典保留准确的独立值布局。当前单元标签只表达顶层选择，传输嵌套值会产生展开成本。
- Native 布局切换以兼容岛为部署单位。滚动替换须遵循原准入机制，部署过程承担版本边界的协调成本。

## 何时重新评估

- 实测表明某一消费边界的压紧或投影成为主要成本时，重查该边界的可达区间、真实分配与完整生命周期，再评估局部策略。
- 在线协议能表达完整嵌套字典及当前单元的独立重建，且能证明实际收益时，重新评估嵌套字典展开。
- 普通字节域、外部持久格式或兼容岛规则变化时，重核布局作者、接收端准入及持久化判据。
