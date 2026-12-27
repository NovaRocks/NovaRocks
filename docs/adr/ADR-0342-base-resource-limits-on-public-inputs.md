---
id: ADR-0342
title: "Base resource limits on public inputs and account for actual allocations in their scope"
domain: [memory-governance, crate-boundary]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0366
    scope: "Only the build-time dependency source assertions for resource estimates."
  - {id: ADR-0365, link: "ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md", scope: "Combined Worker Root metadata allowance only. Preserve independent public format limits."}
partially-supersedes:
  - id: ADR-0190
    scope: "Only the build-time compiler identity checks for resource projections. Library source checks, admission estimates and dependency governance remain active."
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 compiler upgrades, admission estimates and Root metadata accounting"
code-anchors:
  - "novarocks/scalar/types/src/owned_resources/mod.rs"
  - "novarocks/scalar/functions/src/opaque_memory.rs (reconcile_opaque_retained)"
  - "novarocks/scalar/functions/build.rs"
  - "novarocks/resource/memory/src/query_pool/growth.rs"
  - "novarocks/worker/src/root_result_channel.rs"
---

## 问题

升级 Rust 时，怎样保留构造前的容量拒绝、查询越限的首因和最后一个引用退出时的释放，同时让资源判断独立于编译器的版本和提交号？

## 背景与执行事实

同一个数字过去有时承担三种职责。编解码器在构造 DTO 前限制输入规模，标量函数在调用外部库前估计暂存开销，内存层则对实际分配和释放记账。三者的输入和失败时点不同。用 `Arc` 的私有头部、标准库容器扩容规律或某个平台的锁实现推算这些数字，会把运行时判断绑到编译器内部。精确的 rustc 身份也无法证明本次分配的大小。

[ADR-0190](ADR-0190-dependency-direction-by-structure-and-review.md) 已将外部库操作的预留定为准入估计，保留了当时两个构建脚本中的编译器检查。如今必需增长和可选留存已有各自入口。分配器在原作用域内抵扣增长，作用域结束时回收未使用的余额，实际的存储随最后一个引用释放。

## 考虑过的选项

1. 每次升级都重审标准库私有布局并更新版本白名单。**设计否决**。这种检查只说明正在编译哪个版本，无法提供调用方所需的真实申请、容量或释放事实。
2. 将全部库内分配改造成由调用方提供缓冲区和可失败的分配操作。**成本否决**。需要接管第三方实现和升级。Trino 以内存上下文登记增长，DataFusion 对哈希表等结构使用估算。普通查询计量沿用这类做法即可。
3. 由调用方说明数值用途，分别使用公开载荷、准入估计与原作用域的实际归属。**采用**。

## 裁决

- 根 `rust-toolchain.toml` 选择开发工具链，构建记录保存实际 rustc、Cargo、平台和组件。资源模型不读 rustc 版本号或提交。保留 bytes、Arrow 同族和其他直接依赖的来源检查。此次仅替代 ADR-0190 中保留精确编译器检查的决定。
- 显式限额按原入口启用，依据记录数、字段长度、受检的元素布局及操作数计算，保留溢出、错误类型和拒绝顺序。检查本仓的可失败扩容时，在申请前确定目标并检查元素布局，申请后再观察实际容量。`HashMap::capacity()` 描述可容纳的条目数，不能据此推出堆块字节。
- Root 现有 1 MiB 固定额度继续限制元数据载荷。记录、回调、队列和数组按实际公开类型、位置和容量计算，引用字段随所属记录计入，共享记录只计一次。私有引用计数头与平台锁开销由作用域归属。独立的 schema 和 wire 限制、进程占位及发送位置保持原规则。发送位置不足时不应用 ACK。已接收的 ACK 不因后续取消或编码失败回滚。
- 外部库的临时开销允许估计。真实增长继续通过 `set_bytes` 和 `try_set_bytes` 登记，只有单纯的可选容量不足允许放弃留存。控制失败、真实分配失败和查询越限仍由原调用方交付。生成诊断时保留完整错误，避免再次格式化和为结算发起新的可失败申请。

## 接受的妥协（诚实记录）

公开载荷与分配器请求量可能不同，估计也可能偏低。过去仅因私有开销而被 Root 拒绝的临界请求现在可能获准。实际内存仍在原作用域内结算。一次观察到的分配样本只能验证该次操作。升级时仍要运行边界、错误传播、别名存活和释放测试，并重审受影响的库来源。

## 何时重新评估

若出现可复现的峰值、拒绝顺序或资源隔离问题，先区分输入规模、留存和真实分配。某个操作确实需要在执行前保证物理上限，或外部库开放稳定的调用方缓冲区接口时，重新评估只接管该操作的分配路径。Root 改变窗口策略时重新核对固定元数据额度的用途。
