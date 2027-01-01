---
id: ADR-0494
title: "Account Hive file descriptors and schedule final ranges"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive split backpressure and weight"
  - "reference: Trino 484 HiveSplitSource, ThrottledAsyncQueue, HiveSessionProperties and SplitWeight"
related: [ADR-0390, ADR-0399, ADR-0485, ADR-0493]
code-anchors:
  - "novarocks/connector/hive/src/read/splits/queue.rs (Queue::borrow)"
  - "novarocks/connector/hive/src/read/splits/rate.rs (Rate::poll)"
  - "novarocks/connector/hive/src/read/splits.rs (Source::poll, File::take)"
  - "novarocks/coordination/host/src/split/scheduler/target.rs (release_through)"
  - "tests/system-test-runner/src/scenarios/hive_split_pressure.rs (HiveSplitPressure)"
---

## 问题

一个 150MB 的 Parquet 文件排队时占多少空间，交给调度器时有几段，各段占用的调度权重何时归还？

## 背景与执行事实

[Trino 484 的来源](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HiveSplitSource.java#L208-L317)在列举时保留内部描述，借出后才切段。[限速队列](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/util/ThrottledAsyncQueue.java#L49-L81)在借出前取得许可。NovaRocks 现有调度器能按各个 Task 尚未取走的权重选址。Worker 分开报告接收与出队。

## 考虑过的选项

预先切出全部范围会让一个大文件耗尽描述名额。按文件内容长度限制缓冲则会让一个路径很短的大文件直接触发元数据超限。按 Worker 接收回执释放权重会让慢消费者持续获得新工作。

## 裁决

1. 每次扫描独立保留文件描述。计入结构体、路径、选中分区的位置和键值。表、目录实例等共享状态不按文件重复收取。数量达到上限时停止拉取，借出后只要还有余段就保持原占用并回到队尾。估算字节严格超过上限时失败并关闭来源。
2. 每批按请求、当前队列长度和可选每秒速率三者中的最小值借出。限速器按单调时间累计至多一秒空闲额度。需要等待时交回取批线程，由原运行时唤醒。关闭丢弃定时器。借出后按最新分区域再筛一次，筛掉仍消耗本次许可。
3. 默认分段上限为 120MB。剩余长度大于一段且不超过两段时先取一半，奇数字节留给后一段。示例文件分成两段各 75MB。有效表参数优先于本次存储描述的 SerDe 参数。需跳过尾行或头行超过一行时整文件交付。行组仍按原始首个物理列的起始位置归属。
4. 以通用大小 64MB 为默认权重分母，按实际段长计算比例，限制在最小权重和 1 之间，再按百分之一向上取整。示例的两段各计 1。关闭按大小赋权后每段均计 1。沿现有 Split 载荷核对权重，不附加内容缓存位置偏好。
5. 沿用现有调度窗口。在可接收的目标中选择尚未取走权重最小的 Task。接收、重放、真实出队分别处理。只有实际出队进度推进才归还对应在途权重。撤销需求仍走原退休路径。

## 接受的妥协（诚实记录）

描述字节为估算值，未逐次测量分配器开销。文件长度无法反映压缩率和解码成本。限速控制借出批次，短时交付可以突发，实际读请求数还受行组和投影影响。

## 何时重新评估

引入其他格式的切段规则、跨文件共享描述或分桶选址约束时，按各自持有的内存和可读范围复核。
