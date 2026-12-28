---
id: ADR-0363
title: "Let Exchange receivers bound delivery and advertise packing targets"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0319]
partially-supersedes-scope:
  ADR-0319: "Rule 4 split trigger. Publication permits and fanout are unchanged."
partially-superseded-by: [ADR-0434]
partially-superseded-by-scope:
  ADR-0434: "Rule 1 split trigger. Known selected bytes split first and the encoded length still has the final say."
date: 2026-12-21
provenance:
  - "discussion: 2026-12-21 Exchange receiver limits and independent demand registration"
code-anchors:
  - "novarocks/execution/kernel/src/exec/operators/data_stream_sink.rs (ENCODED_BATCH_TARGET)"
  - "novarocks/execution/kernel/src/runtime/task/io/exchange_stream_sender.rs (select_delivery)"
  - "novarocks/rpc/codec/src/rpc.rs (RpcMethod::client_limits)"
  - "novarocks/rpc/codec/src/exchange_unit_codec.rs (grantable_delivery_payload_bytes)"
---

## 问题

当不同 Worker 的接收容量不同时，生产者如何确定批次、一次发送的内容以及何时登记下一项？

## 背景与执行事实

[按角色准备配置](ADR-0282-role-local-trino-properties-preparation.md)使同一 Worker 的出站和入站面对不同的接收方。
[分组构建器](ADR-0319-share-partitioned-output-batches.md)按段追加，编码可能展开字典。广播共用一次编码。
[整项授信](ADR-0311-fund-complete-exchange-unit-byte-ranges.md)要求先登记已编号的长度。
接收端先更新信用，再返回登记结果，所以订阅可能先送达信用。
[WorkerService](ADR-0353-separate-worker-rpc-from-role-policy-and-execution.md)按方法安装解码器，登记和数据投递共用 Data 连接。

## 考虑过的选项

- **用发送端普通请求上限切批并合包，设计否决。** 本机入站配置无法代表任何远端的接收能力。
- **先取得各目的端硬界再生产，成本否决。** 可以适应较小的接收上限，但首次生产要等远端，广播还要协调多个目的端。
- **生产时独立切批，由接收端给出合包目标并执行硬界，采纳。** Trino 484 以常规 1 MiB 构建目标的两倍切页，消费端请求目标允许首页越过。推送协议可在现有登记响应返回目标，并由发送端按实际 protobuf 长度判断。

## 裁决

1. **先切批再编号。** NRU1 超过 2 MiB 且含多行时，按行序重切、重编码。保留原发布许可和广播共享。单行直接发布，已编号的项只能按原字节重放。
2. **接收端控制硬界。** Worker 以 `exchange.http-client.max-response-content-length` 限制 Deliver 的 protobuf 字节数，默认 64 MiB。gRPC 四字节长度必须可表示，正文另计五字节帧头。单项可授信长度扣除无附件的最坏必要信封，必须剩余正空间。任一登记项越界都返回 EXCHANGE 205 及请求值和限制值。随包登记先于本包接管。
3. **目标随流保存。** Register 每次返回接收端 `exchange.max-response-size`（默认 16 MiB，按 Trino 最小 1 MiB）与硬界的较小值。响应缺失正值按协议错误处理。订阅只更新流事实。合包目标未知或首项连信封已超过目标时，单发已获信用的首项。否则取最长可发送前缀，依次试加 End 和 Backlog，合计不超过目标。
4. **登记不能依赖数据位置。** 只有下一包实际能声明首个待授信项时，才为随包登记让路。原退避、去重与结束顺序继续有效。控制回复超限可能发生在登记生效后。永久拒绝终止重发，仅凭状态码不能推断接管。

## 接受的妥协（诚实记录）

极小的接收硬界会拒绝单行分别能放下的多行项。偏斜行和字典展开可能多次编码。订阅抢先时允许增加调用次数，以免首批进展依赖控制回复。登记目标最多增加六字节，仍受相同的控制回复预算约束。

## 何时重新评估

若实际部署频繁拒绝较小硬界下的多行批次，或有测量证明重编码和首次单发主导成本，重新比较首批协商、广播共享和预切策略。引入压缩或修改单项信封时，重新核对长度计算和可授信载荷。
