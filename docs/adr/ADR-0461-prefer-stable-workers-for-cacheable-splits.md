---
id: ADR-0461
title: "Prefer stable workers for cacheable splits"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0390
    scope: "Decision 1 only, prefer eligible workers before comparing outstanding weights. Keep split delivery and accounting intact."
    link: "ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md"
related: [ADR-0399, ADR-0460]
date: 2026-12-30
provenance:
  - "discussion: Iceberg cache affinity, scan placement and Task windows"
  - "reference: Trino 484 StableHostAddressProviderConfig, NodeSchedulerConfig, UniformNodeSelector"
code-anchors:
  - "novarocks/connector/iceberg/src/typed_read/split_enumerator.rs (range_affinity_key)"
  - "novarocks/query/statements/src/coordination/activation.rs (Activation::prepare)"
  - "novarocks/coordination/host/src/split/scheduler/affinity.rs (ScanAffinity::select)"
  - "novarocks/coordination/host/src/split/scheduler.rs (SplitAssignmentScheduler::place_suffixes)"
---

## 问题

BE 的缓存保存在本机。每次查询都从新的轮转起点分配分片，同一个对象的同一段可能在很多台机器上重复填充。怎样增加同机复用机会，又让仍有空间的 Worker 能继续读？

## 背景与执行事实

FE 已经按 Fragment 的完整目录要求放置 Task。一个 Worker 可承担多个 Task，各 Task 的未取走权重和各扫描的窗口独立变化。当前窗口可能暂时满，下一轮又能接收。进程重启后安装 ID 可以不变，原查询仍指向原进程。

## 考虑过的选项

- 继续仅按未取走权重分配，简单，重复查询容易把小范围扩散到所有节点。
- 要求首选节点接收，热点和速度较慢的读者都可能让其他节点空闲。
- 保留原有放置与窗口，给同一段数据选择稳定的首选集合，在可接收者中应用偏好。采用此方案。

## 裁决

1. Iceberg 用已绑定目录的 `fs.cache.enabled` 决定是否为远程数据分片提供范围键。将完整对象位置的 UTF-8 字节长度、位置、最终起点与长度按顺序做 SHA-256 摘要，数值按大端 64 位编码。普通、历史和差量枚举按最终切分取值。删除附件随主分片，系统关系与 `table_changes` 不产键。TTL 为零仍保留偏好。缓存授权、代际与页身份继续由 [ADR-0460](ADR-0460-select-iceberg-file-caches-per-catalog.md) 决定。
2. FE 激活时从原 Task 的进程身份找同一次投影的安装 ID。只在该扫描的冻结目标中按进程去重。按长度定界的范围键与安装 ID 计算 XXH3 分数，取分数最高的 k 个，平手依次按安装 ID、进程 ID 升序。重启后同一安装通常保持排名，重名时仍保留不同进程。先按实际进程数收窄 k，再使用可复用堆。无键、全选或关闭偏好时跳过排名。
3. 仅改变[扫描选址决策](ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md)第 1 条的候选集。每次处理队首，首选中有需求且有余量的 Task 优先，再按跨扫描未取走权重和原轮转顺序选一个。首选全部不可接收时，从其他可接收目标中按相同规则选。全部满且仍有需求才等进展。权重或字节达到原软阈值即满，已选未发也占窗口。已放置的分片不改派，失败沿原协议结算。
4. 两个 Trino 设置均在角色准备时读取，详见[配置指南](../guides/zh/user-guide/configuration/query-keys.md#分片的缓存亲和)。FE 只利用本次执行已知的进程、窗口和分片事实，无额外查询或节点探测。

## 接受的妥协（诚实记录）

Trino 484 在部分首选不可用的情况下可以等待。这里允许外溢，可能多填一份页。排名仅增加复用机会，命中仍取决于进程、授权、代际、TTL 和实际留存。内部哈希值和实际目标顺序不属于用户协议。

## 何时重新评估

若多节点实测显示小分片的排名成本主导调度，或外溢造成持续的大量重复回源，结合负载分布、缓存命中量和队列进展重新评估。
