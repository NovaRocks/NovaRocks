---
id: ADR-0366
title: "Estimate public requests and settle retained storage without binding builds to the lockfile"
domain: [memory-governance, crate-boundary]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0342
    scope: "Only the build-time dependency source assertions for resource estimates."
  - id: ADR-0190
    scope: "Only the temporary retention of resource checks in the scalar build scripts."
  - id: ADR-0170
    scope: "Only rule 8 on pinning private sizes for Arrow, bytes and codec operations covered here."
date: 2026-12-22
provenance:
  - "discussion: 2026-12-21 public memory estimates, output custody and Cargo build inputs"
code-anchors:
  - "novarocks/scalar/functions/src/opaque_memory.rs (reconcile_opaque_retained)"
  - "novarocks/scalar/functions/src/arrow_result_custody.rs (retain_copy_backing_with_source_transfer)"
  - "novarocks/scalar/constant-types/src/lib.rs (ConstantValidation)"
  - "novarocks/worker/src/root_result_channel.rs (RootSegmentBuilder)"
  - "novarocks/worker/src/guarded_bytes.rs (bytes_with_exit_guard)"
---

## 问题

调用第三方库时，怎样在构造前估算工作量、在交付前结算存储，并判断哪些变化需要重新编译或拒绝执行？

## 背景与执行事实

同一列可以只有两行布尔值，却持有一个容量远大于两位的缓冲区。切片可以共享整块存储，复制也可能沿用原字典。按行数推算的字节、操作中同时存在的对象和返回后仍被引用的容量，分别回答不同的问题。

| 时点 | 可用事实 | 谁据此做决定 |
|---|---|---|
| 构造前 | 输入记录、类型、偏移、显式容量及追加量 | 调用方检查可表示性和实际额度，向原宿主请求操作预留 |
| 构造中 | 临时表、自有申请、真实分配 | 自有分配遵守所在作用域的授权，分配器按现行规则记录归属 |
| 交付前 | 来源和索引的存储身份、结果基址、可见容量、仍存活的持有者 | 结果作者抵扣已有登记与预留，申请不足的部分 |
| 交付后 | 切片、别名、传输引用和守卫 | 最后一个持有者释放存储，协议进度单独推进 |

根清单和 `Cargo.lock` 确定依赖要求与解析结果。包的名称、版本和来源无法证明某次构造的堆布局。用构建脚本监听工作区锁文件，或把它编译进源码，会让共享库直接依赖无关包的解析记录。

## 考虑过的选项

- **用版本、特性或私有结构尺寸证明估计上界，设计否决。** 升级时可尽早提醒维护者，代价是把库内实现变成产品准入条件。即使依赖身份完全相同，分配容量和别名关系也会随输入改变。
- **只计可见长度，设计否决。** [RisingWave 的缓存估算](https://github.com/risingwavelabs/risingwave/blob/1853d7333572f75e322d53a3e7e81f580729307b/src/common/estimate_size/src/lib.rs#L27-L72)适合按值快速估计。Arrow 切片可能保留背后的整块存储，必须考虑基址和可见容量。
- **按公开请求估算，再按存活存储结算，采纳。** [DataFusion 的批次计量](https://github.com/apache/datafusion/blob/3c2cd09da4ad39040ea5266b6bea59bb55d1d0cf/datafusion/common/src/utils/memory.rs#L122-L168)按公开身份去重，[排序路径](https://github.com/apache/datafusion/blob/3c2cd09da4ad39040ea5266b6bea59bb55d1d0cf/datafusion/physical-plan/src/sorts/stream.rs#L127-L145)按产出调整预留。[Databend](https://github.com/databendlabs/databend/blob/38d782fa135715b0a12034e0d6fa7dfd94b7646f/src/common/base/src/mem_allocator/tracker.rs#L330-L355)由分配入口记录实际分配。NovaRocks 继续使用原宿主和分配归属。

## 裁决

1. **依赖身份由 Cargo 管理。** 资源代码和测试不读取、嵌入或监听工作区锁文件，不另存版本清单。保留 `--locked`、cargo-deny、跨包类型检查和根 `[patch]` 评审。升级时复验实际协议、端序、深度、错误与生命周期。开发能力仍由 `development::emit()` 声明。
2. **按公开需求预估。** 记录本仓指定的布局、长度、容量、实际复制和遍历。共享 `Bytes` 保留来源与引用，克隆不增加显式复制请求。库内头部、增长策略、闭包和私有枚举不单独定价。真实申请、偏移溢出、不可表示的中间步骤及取消仍在原处检查。
3. **按额度来源拒绝。** 外部明确给出的容量、来源底数和记录数仍然生效。`ConstantValidation` 区分显式留存额度与输入推导值。缺少显式额度时仍计算公开容量并检查溢出。单项估计偏低本身不能拒绝合法结果。
4. **同一宿主结算净增长。** 复制结果按身份排除来源和索引，新增容量只计一次。留存包括实际存活的自有守卫，已单独登记的宿主块和构造暂存不再加入。缩小立即归还。增长先抵原预留，余额不足时只向原宿主申请一次净缺口。成功后更新两份余额。拒绝时保持原账、原错误与清理责任，结果不得发布。
5. **归属跟随实际生命周期。** Root 按 [ADR-0365](ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md) 统计未确认数据段的向量容量。ACK 推进队列，发送方仍持有的存储随最后一次引用释放。分配归属沿用 ADR-0167 的分段规则，查询层级、增长记账与 Worker 压力处置分别遵守 ADR-0318、ADR-0337、ADR-0345。自有对象继续遵守 ADR-0170 第 5 条及已生效的例外。

## 接受的妥协（诚实记录）

估计可能偏高，也可能在构造完成后才暴露缺口。宿主拒绝追加时，已完成的构造工作会丢弃。依赖检查不证明上游行为完全相容，尤其是本地路径替换，仍依靠评审和行为验证。

## 何时重新评估

若实际观测表明某个算子的临时峰值反复导致查询失败，先用同一输入核对请求、实测增长和最后引用，再调整公开参数或操作窗口。若上游提供可拒绝的预留接口或稳定的共享分配身份，重新评估接入收益、热路径成本和别名释放行为。若协议或产品要求新增硬限制，先明确单位、来源和拒绝时点。
