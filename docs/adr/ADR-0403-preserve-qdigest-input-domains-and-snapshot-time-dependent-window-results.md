---
id: ADR-0403
title: "Preserve QDigest input domains and snapshot time-dependent window results"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related: [ADR-0309, ADR-0364, ADR-0402]
date: 2026-12-26
provenance:
  - "TRC-11-20, Trino 484 and Airlift 451 quantile digest semantics"
code-anchors:
  - "novarocks/scalar/functions/src/aggregate_values/public_qdigest.rs (PublicQDigest)"
  - "novarocks/scalar/functions/src/pure_catalogue.rs (PureAggregateWindowRoute)"
  - "novarocks/scalar/aggregate-functions/src/public_digest_registration.rs (register)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_adapter_tracked/fold.rs (FrameFold)"
  - "novarocks/execution/kernel/src/runtime/host_clock.rs (monotonic_seconds)"
---

## 问题

QDigest 的公开字节使用同一个整数空间表达三种输入。怎样保留查询的值域，怎样让分组、分阶段合并与窗口得到一致的类型和有效的字节？

## 背景与执行事实

Trino 484 中 `qdigest_agg` 有九条签名，`merge(qdigest(V))` 只有一个参数化签名。BIGINT 直接保留整数，REAL 和 DOUBLE 各自映射为有序整数。将 9007199254740995 转为 DOUBLE 后无法精确恢复。公开字节也不能指出调用方采用了哪一种映射。

外部摘要可能带衰减率和单调时钟基准。合并两棵树时，时间越过重标定阈值会改变权重甚至节点数。窗口在计算输出长度后还会按批次写入结果，若两次各读一次时钟，长度预算可能失效。

## 考虑过的选项

按二进制载体选择合并函数会混淆 HLL 和 QDigest。为三种域分别安装对外合并签名会让公开目录偏离 Trino，冻结时还可能丢失输入和返回类型的约束。按语句开始时间统一衰减会改变跨秒读取的反查结果。

## 裁决

1. 在类型、冻结包和结果层保留三个独立名义域。显式 VARBINARY 转换透传字节，消费时才按预算解码。对外来坏字节和非法分位分别记录行错误，保留 484 的错误类别及 TRY 行为。
2. 同一聚合定义按已选重载绑定实现和生命周期，覆盖检查要求每个键恰好有一个实现。QDigest 的泛型合并从输入继承完整域。构建按逻辑参数选择重载，排序通道单独校验。调用内排序使用 Single。跨阶段状态保留独立标记，公开合并的输入与 combine 都比较误差上限和衰减率，构建 combine 按构建状态的规则合并。
3. 由执行宿主提供单调时钟，反查保留每次实际读取。公开目录遵循 484 的确定性展示，执行按易变调用处理。合并窗口将首次折叠结果保存在分区内并记账，后续写出复用这些字节。前缀之外的帧按有效输入重建。

## 接受的妥协

合并窗口增加了保存结果的内存开销。压缩位置受输入次序影响，跨布局检查加权秩范围，只有固定布局才逐字节比较。484 在聚合内部排序的窗口中可能因状态复制失败而报错。NovaRocks 对这类合法输入按逐帧有序分组的结果验收。

## 何时重新评估

增加其他摘要域、支持可撤销的压缩状态、修改窗口布局计算方式或更换执行时钟来源时，复核公开兼容性和计量边界。
