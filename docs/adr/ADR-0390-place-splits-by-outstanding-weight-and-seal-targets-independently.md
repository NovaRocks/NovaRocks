---
id: ADR-0390
title: "Place splits by outstanding weight and seal targets independently"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0347
    scope: "Decision 6 only: the 4,096-item window, the merged estimate from queue snapshots and the wait at send time, plus the per-section item limit named in decision 4. Keep the 64 MiB window, soft thresholds and receipts that settle only their own operation."
    link: "ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md"
related:
  - "ADR-0461-prefer-stable-workers-for-cacheable-splits.md"
  - "ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md"
  - "ADR-0399-let-the-execution-writer-own-split-assignment.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-24 split placement, queue window size and independent target sealing"
  - "reference: Trino 2162c006a71, UniformNodeSelector, SourcePartitionedScheduler, HttpRemoteTask, NodeSchedulerConfig"
code-anchors:
  - "novarocks/server/coordinator/src/query_execution/split_assignment/scheduler.rs (SplitAssignmentScheduler::advance, place_suffixes, issue_updates, can_fetch)"
  - "novarocks/server/coordinator/src/query_execution/split_assignment/scheduler/target.rs (TargetScan)"
  - "novarocks/server/coordinator/src/coordination/writer/splits.rs (SplitSupply::advance)"
---

## 问题

一个扫描的 Split 要分给多个 Worker。其中一个迟迟不回执，或读得比别人慢时，新 Split 该给谁，何时再取下一批，其他 Worker 何时得知输入已经结束？

## 背景与执行事实

| 事实 | 对分配的影响 |
|---|---|
| Connector 每次最多交出 256 个 Split，每个带一个估计权重，标准大小为 1 | 权重只反映大约有多少工作，看不出要读几列、能跳过多少 |
| 同一 Task 一次只有一个普通更新在途，回执只说明 BE 收下了 | 回执不能说明工作已被取走 |
| BE 约每 250 ms 报告一次各扫描队列的接收与取走位置，队列先进先出 | FE 能准确知道哪些 Split 已离开队列，但总晚一点 |
| 单个 Split 的描述可达几十 MiB，例如很长的删除文件清单 | 只看权重会低估描述占用的内存 |

## 考虑过的选项

- **按未取走的权重选，等回执的目标也参与，采用。** Trino 的 `UniformNodeSelector` 选排队权重最小的节点，有更新在途不影响候选资格。
- **只选能立即发送的目标，设计否决。** 回执先到的目标会独吞整批，健康的小扫描因此倾斜。
- **按目标数预留份额，设计否决。** 留给慢目标的份额挡住下一批，还要另定保留多久。没有找到采用它的成熟系统。
- **窗口沿用 4,096 项，设计否决。** 按默认 128 MiB 一个计算约合 512 GiB。放得进窗口的扫描一开始就分完，看出谁慢时已经没有 Split 可以改分。
- **窗口取 256 项而不看权重，设计否决。** 小文件的权重最低为 0.05，256 个只相当于 13 个标准 Split，很快读空。
- **窗口随消费速度增减，待评估。** Trino 的第二级窗口靠及时发现队列读空来放大。这里约 250 ms 才知道一次，合成模型中健康的快扫描反而变慢。

## 裁决

1. **按未取走的权重选址。** 带缓存亲和的分片先按 [ADR-0461](ADR-0461-prefer-stable-workers-for-cacheable-splits.md) 选取可接收的首选目标，首选均不可接收时使用以下全部候选。 每个 Split 选定一次，之后不改派。候选是仍需要这个扫描且窗口有余量的目标，等回执或尚未安装的目标同样参选，因为它迟早要读完并封口。比较的是该 Task 全部扫描中已选定、BE 尚未报告取走的权重之和。平手时轮流，起点由查询标识和扫描算出，使小查询不会总落到同一个 Worker，同一查询又能重现。
2. **窗口是 256 个标准权重或 64 MiB。** 每个目标的每个扫描各算各的，占用只取自 FE 的分配账本，不与 BE 快照相加。两者都是软阈值，未达到时可以再放一个，因此超过 64 MiB 的单个 Split 也能放进空队列。不另设项数上限，也不提供配置。256 取自 Trino 生产默认的 `node-scheduler.max-splits-per-node`。
3. **窗口只在选址时检查。** 放不下的 Split 留在扫描侧，等 BE 取走后再选。选定之后，发送只受真实报文上限约束。扫描侧分完就取下一批，不看窗口余量，所以每个扫描在 FE 最多多留一批。调度器存活期间每次唤醒都应用最新进展，投递是否完成只用来判断能否结束。
4. **各目标独立投递与封口。** 一个目标的回执未到，不影响其他目标收到后续 Split 和封口。源自然结束、关闭成功且扫描侧分完后，封口随各目标最后一段发出，没有 Split 的目标单独收到一次。目标不再需要扫描时丢弃它名下未发的部分，不转给别人。结果未知仍由原操作重放。

## 接受的妥协（诚实记录）

已分给卡住目标的部分要等它恢复。每个 Split 只要几毫秒的扫描，可能在两次进展之间读空队列。合成模型中，每个 5 ms 的扫描因此慢约 40% 到 55%。几百个 Split 的小扫描仍在开始时就分完，一个目标慢仍要等它。FE 要按序号保留未取走项的权重与字节，每个 Task 还可各有一次更新在途。合成模型的数字来自离散事件模型，没有经过产品测量。

同一文件在不同查询中会落到不同 Worker。启用 Worker 文件缓存（ADR-0336，默认关闭）时，重复的小查询要等各 Worker 都读过这些文件，才能稳定命中，热数据也会在多个 Worker 上各存一份。旧规则固定从第一个目标开始，小扫描碰巧总能命中，但那不是亲和保证。Trino 由 Split 携带亲和键，把相关内容送往同一批 Worker，这里没有这项机制。

## 何时重新评估

- 产品测量显示队列经常在两次进展之间读空时，先缩短进展上报的间隔，再评估随消费速度调整窗口。
- 部署依赖 Worker 文件缓存的命中率时，参照 Trino 的亲和键，为候选目标增加偏好。
- Connector 开始产生只能在指定节点读取的 Split 时，重新定义候选目标。
- FE 保留的在途更新在实际负载中成为内存压力时，评估跨 Task 的发送总量限制。
