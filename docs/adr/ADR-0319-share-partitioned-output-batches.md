---
id: ADR-0319
title: "Batch exchange output by destination and delivery order"
domain: [pipeline-execution, memory-governance]
status: active
supersedes: []
partially-supersedes: [ADR-0313]
partially-supersedes-scope:
  ADR-0313: "Rule 9 sender finalization granularity. The Driver still owns work pages and scheduling."
superseded-by: null
partially-superseded-by: [ADR-0363, ADR-0422]
partially-superseded-by-scope:
  ADR-0422: "Rule 5 sealing and corresponding rule 1 builder sharing for ordinary unordered relational Gather. Shared stream coordination remains."
date: 2026-12-11
provenance:
  - "discussion: 2026-12-11 partitioned output builders and small partial limits"
code-anchors:
  - "novarocks/execution/kernel/src/exec/operators/data_stream_sink/output_groups.rs (OutputGroups)"
  - "novarocks/execution/kernel/src/exec/operators/data_stream_sink.rs (DataStreamSinkOperator)"
  - "novarocks/execution/kernel/src/exec/chunk/output_batch.rs (OutputBatchBuilder)"
  - "novarocks/execution/local-compiler/src/stream_sink.rs (StaticStreamContract)"
---

## 问题

跨 BE 的 Exchange 如何让多个 driver 的小输入填满目的批，同时保留逐流顺序、及时交付小 LIMIT 和原发送背压？

## 背景与执行事实

路由把输入原行号映射到流。发送方可以累积同一目的地的行，按实际输出布局构造独立可解码的 Unit。Task 冻结的行、字节政策沿 [ADR-0248](ADR-0248-parquet-reader-sizing-and-scan-output-policy.md) 从原准备入口传递。构造时的原内存归属和 [ADR-0311](ADR-0311-fund-complete-exchange-unit-byte-ranges.md) 的发送留存、信用、接管分别结算。

## 考虑过的选项

- 各 driver 各自累积所有无序目的流，设计否决。同一目的流的稀疏输入会随 driver 数分散，不能形成足够大的 Unit。
- 共享组随后为每一批授予全局发表顺序，成本否决。无序边允许各 driver 分别发表。有序边使用 driver 私有组保持作者窗口的顺序。
- 为广播预留所有流的本地位置后原子发表，成本否决。逐流本地入队可复用一个 backing，各流沿自身信用推进。
- 按行维护精确的统一字典，成本否决。已有字典可共享同实例的值表，交替的值表可以按已累积数据的实际大小展开或封批。

## 裁决

1. LocalCompiler 在发送合同冻结交付顺序。无序输出按实际流建立共享组，有序输出为每个 driver 建立同形的私有组。等价广播流共用一组。分桶使用物理布局求原行号，再映射到有效流。
2. 组行上限来自 Task，组字节软目标等于 Task 字节目标与分区缓冲预算按有效组数均分所得字节数的较小值，均分至少为一字节。组数在绑定时确定。合法宽行可以跨过软目标。writer multiplex 的字节目标直接来自同一 Task 政策。
3. 共用构建器接受整块、连续范围和稀疏原行号。连续范围保管 Arrow 引用，稀疏追加构造目的列。字典同值表时只追加键。更换值表时，按前缀展开量选择展开当前批或先封出原字典前缀。追加时确定边界，锁内移出封出部分，锁外组装。
4. Driver 持有自己的封出部分。原边开通且所属发送缓冲可开始时才编码。一轮推进处理一个封批或一组 End。广播循环逐流发表一份载荷，遇设栅流停在当前位置，随原 Task 停止清理。真实线路上限触发的子批继续使用同一发布许可。首次被本地接受的载荷计一个 Unit 和其行数。
5. 直接根为有界部分 LIMIT 且其冻结上界不超过 Task 行上限时，在非空追加后立即封出。最后一个结束的 driver 逐步发表共享组尾批，再给各活跃流一次 End。私有组由其作者在登记结束前刷完。接收端继续按 [ADR-0306](ADR-0306-exchange-consumers-publish-ordered-input-prefixes.md) 交接就绪前缀。

## 接受的妥协

热点无序流的 driver 会争用同一组锁。多个 driver 可以依据同一个发送缓冲快照开始推进，且宽行可以超过批软目标。组预算和发送背压通过各自的真实结算作用域承担。当首批由上界已知的部分 LIMIT 触发时，可能有多个小 Unit。

## 何时重新评估

在实际负载证明热点组锁、交替字典或分区字节软目标占据可观成本时，按真实目的地、Unit 数、行数与内存归属核对。实现跨来源归并时，由计划冻结新增的输入顺序合同。
