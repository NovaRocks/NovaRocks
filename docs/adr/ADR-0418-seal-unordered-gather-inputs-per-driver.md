---
id: ADR-0418
title: "Seal unordered Gather inputs per driver"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0319
    scope: "Rule 5 sealing and the corresponding rule 1 builder sharing for ordinary unordered relational Gather only. Stream ownership and end coordination remain shared."
    link: "ADR-0319-share-partitioned-output-batches.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 local batching policy for ordinary unordered relational Gather"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
symptoms:
  - "第一批已经扫出来了，为什么还要等所有发送端结束？"
  - "StreamBatching::PromptGather"
code-anchors:
  - "novarocks/execution/local-compiler/src/stream_sink.rs (lower_core)"
  - "novarocks/execution/local-program/src/sink.rs (StreamBatching)"
  - "novarocks/execution/kernel/src/exec/operators/data_stream_sink/output_groups.rs (StreamOutputPolicy::seal_after_append, OutputGroups::private_builders)"
  - "novarocks/execution/kernel/src/exec/operators/data_stream_sink.rs (DataStreamSinkOperator)"
---

## 问题

多个 pipeline driver 向一个接收端汇集无序关系数据时，谁决定何时把已有行封成可发送的批次，谁决定整条流何时结束？

## 背景与执行事实

一个 Task 可以有多个 driver。某个 driver 已经交出几行，随后可能长期等待下一个 split。共享构建器能合并多个 driver 的小批，但未封出的行对接收端不可见。边已经开通且有发送额度，也无法推进这些行。

| 层次 | 能作的决定 |
|---|---|
| 本地编译 | 还能分辨普通关系流、专用载荷、顺序要求、Singleton 和广播。后两种分布在路由层都可表示为 `Unpartitioned`。 |
| driver | 拥有当前输入、正在构建的批次、已经封出但尚未交付的部分及其进度。 |
| 发送组 | 以实际流身份协调发送、撤回和结束。一个 driver 暂时无输入，其他 driver 仍然可以产出。 |

## 考虑过的选项

- **普通无序 Gather 按输入封批（采纳）。** Trino 484 在 [LocalExecutionPlanner](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/sql/planner/LocalExecutionPlanner.java) 为单节点输出选择直接交付，[TaskOutputOperator](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/operator/output/TaskOutputOperator.java) 将非空输入页分段交给输出缓冲。NovaRocks 保留分区与广播现有的合批收益。
- **按接收者数量或路由形状判断（设计否决）。** 一个接收者也可能对应广播、分区或专用写入。拓扑规模不能决定计划用途。
- **跨输入等到批满或结束（设计否决）。** 可以减少编码次数，但没有下一批时，把已产生行的交付绑定到尚未完成的上游读取。
- **按时间刷出小批（成本否决）。** 有机会合并短时间内到达的多批数据，同时要增加计时、唤醒、撤回和收尾之间的协调，等待时间也随调度变化。

## 裁决

1. **先定合批，再降路由。** 仅普通流、Singleton、关系载荷和无序输入同时成立时冻结 `PromptGather`。这一选择随本地程序交给发送端。RPC、接收顺序和需求驱动交付的合同保持原样。
2. **每个 driver 独立封批。** 按原行数与字节政策切分，非空追加后将尾部一并封出。构建时不持有跨 driver 的合批锁，空输入不造数据页。原边允许且可保留发送数据时才编码，真实线路上限仍可要求重切。
3. **背压保留进度。** 发送受阻时由原 driver 保管未交出部分。恢复后从原位置继续，撤回按原流处理。接收确认、重放和缓冲规则不变。
4. **一条流只结束一次。** 各 driver 在登记完成前交出或按规则撤回已接收的部分。最后完成的 driver 对仍活动的流发出 End。提前封批不赋予任何单个 driver 提前结束整条流的权力。

本条调整 [ADR-0319](ADR-0319-share-partitioned-output-batches.md) 第 5 项及其在第 1 项中的构建器共享范围。广播、哈希分区、有序归并和专用写入沿旧策略。小型部分 LIMIT 的及时封批条件仍独立生效。接收端合包和线路限制见 [ADR-0363](ADR-0363-let-exchange-receivers-bound-delivery.md)。

## 接受的妥协（诚实记录）

更多小批可能增加编码、队列与传输开销，多个 driver 也各有构建状态。保证只覆盖发送端已收到的非空输入。过滤可能积累稀疏行，阻塞算子可能尚无输出，接收端和 HTTP 分页仍按原就绪条件推进。Worker 接纳 split、接收端取得行、客户端收到非空页应分别观察。

## 何时重新评估

- 当同一数据布局下，发送批量分布与 CPU、吞吐测量表明小批开销主导时，比较有唤醒支持的限时合批与接收端合包，仍须覆盖长时间没有下一批的情形。
- 当引入新顺序语义、输出载荷或分发方式时，在仍有完整计划信息的编译边界重新判断适用范围。
