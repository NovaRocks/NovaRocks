---
id: ADR-0337
title: "Account query growth before allocation and reconcile actual storage"
domain: [memory-governance, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - {id: ADR-0365, link: "ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md", scope: "Root metadata reservation in rule 4. Preserve query accounting, delivery positions and ACK order."}
partially-supersedes:
  - {id: ADR-0318-account-worker-memory-by-trino-query-hierarchy.md, scope: "Prepayment and yielding during first-failure publication"}
  - {id: ADR-0197-observation-owner-shards-and-coverage-shadow.md, scope: "Funding region naming and sizing rationale"}
  - {id: ADR-0311-fund-complete-exchange-unit-byte-ranges.md, scope: "Funding of Exchange capacity and backing"}
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 Worker query growth, operator peaks and independent transport windows"
code-anchors:
  - "novarocks/resource/memory/src/query_pool/growth.rs (MemoryGrowth)"
  - "novarocks/resource/memory/src/query_pool/limit.rs (AttemptMemoryLimit)"
  - "novarocks/resource/memory/src/lane/store.rs (RecordRegion)"
  - "novarocks/execution/kernel/src/runtime/query_memory.rs (OperatorMemoryContext)"
  - "novarocks/worker/src/root_result_channel.rs (RootProducerHolder, RootSegmentBuilder)"
---

## 问题

查询中的多个算子并发扩容时，怎样提前发现越限、避免重复计算真实分配，并让已经接收的数据继续排空？

## 背景与执行事实

一个 Worker 上的同一 QueryId 共享上限。Task 汇总本身及其子域的用量，同一次尝试共享首因。
线程可以先收到另一线程尚未上报的分配对应的释放，因此检查时的已计值允许为负。
池、查询和当前线程的观测各有发布时间。它们无法组成瞬时物理内存快照。

| 持有者 | 负责的事实 |
|---|---|
| 操作的 `Growth` | 已计入上限、尚未兑现的余额。同步执行期间只有同一来源的分配可以抵扣。 |
| 原分配记录 | 尾标、真实块数与线程槽固定原代次。作用域关闭后，真实存活量转入节点残留。 |
| `OperatorMemory` | 每实例按需开一个子域。测量只保留被动观测，快照不延长子域寿命。 |
| Exchange 和 Root | 信用、位置、顺序、交付和 ACK。最后一个存储别名可能晚于消费或确认退出。 |

## 考虑过的选项

- **所有增长先等池有余量（设计否决）。** 容易限制在途量，但会堵住释放在途数据所需的接收路径。参照 Trino 484 的 `QueryContext`、`MemoryPool` 与 `DirectExchangeClient`，区分查询上限、普通登记、条件尝试和网络窗口。
- **只在分配后检查（设计否决）。** 实现简单，却无法在大表替换前拒绝已知装不下的增长。采用 Trino `BigintGroupByHash` 提前计入新表的思路，额外核对完整目标，避免跨线程先报释放产生的负数掩盖过大的单次请求。
- **按每次分配同步所有层级（成本否决）。** 可缩短观测滞后，但会给热路径增加共享写入。保留原有线程批量，接入可预见的大结构增长。
- **把并行峰值相加（设计否决）。** 无法从不同时间的最高值还原并发用量。沿 Trino `OperatorStats` 取最大实例。

## 裁决

1. **完整目标与差额分别判断。** 提高余额前先刷新本线程属于该查询的待报量。完整目标和加上差额后的已计都须能装进查询上限。必需增长不等待池空闲。条件尝试还检查池余量，失败撤销试记、保留旧余额，不发布失败峰值。增长拒绝保留完整目标、差额及原有符号已计。
2. **余额只消费一次。** 实物分配按原大小和块数记录，抵扣部分不再增加已计。释放按真实分配退款，不恢复操作余额。同步退出或切换、抵扣达 1 MiB 或余额耗尽时，结转查询与池的未兑现汇总。操作退出退余。普通分配保持原批量。
3. **只交付完整首因。** 首个取得登记权的真实越限报告保留原快照。竞争读取由内存层完成，外部只见 `Open` 或 `Exceeded`。增长拒绝和条件放弃前再次检查。退款不清除首因，发布过程不生成调度理由。
4. **窗口只管流控。** Exchange 的单位顺序、累计授信和背压沿用原协议。Root 先取得发送元数据位置再应用累计 ACK，保留原布局和位置检查。查询载荷及元数据按实际分配归属，借用已有载体不重计。保留原角色分工及 FE 可见性。
5. **观测保留缺失。** 映射到真实实例但未开子域可报零。只有测量行而无实例证明时保留缺失。跨实例和跨节点都取最大值，保留截断事实。
6. **查询与服务分区隔离。** 64 段按需申请，每段 4,096 条，每条 64 B，段存储合计最多 16 MiB，另有管理结构。扣除 256 个常驻位置后两区各 130,944 条。保持既有隔离和容量，避免一侧挤占另一侧。该划分按存储成本选定，不能推导并发上限。查询必要记录耗尽按资源失败交付，服务组失败则遮蔽外层归属。指标 `region="funding"` 继续指查询区。

## 接受的妥协（诚实记录）

必需增长能让池出现负余量。尚未兑现的余额已计入查询，物理用量可能较低。小额抵扣的汇总有短暂滞后，安全点检查也无法阻止所有实际分配越限。两区各半沿用原基线，尚无负载证据说明怎样调配能降低一侧耗尽而不伤害另一侧。实例峰值只反映接入该实例的分配。

## 何时重新评估

- 若实际负载显示批量滞后导致持续误判，并且测量表明更频繁的共享更新开销可接受，重评批量与发布时机。
- 若出现单区持续耗尽，按活跃、残留保留和待回收记录数核对实例开立、别名及恢复速度，再评估两侧容量和段存储成本。
- 若改变结果窗口或引入池阻塞，重新核对消费、ACK、取消和原输入排空的推进条件。
