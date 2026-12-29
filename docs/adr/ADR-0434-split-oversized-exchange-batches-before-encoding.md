---
id: ADR-0434
title: "Split oversized Exchange batches before encoding"
domain: [pipeline-execution, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0363
    scope: "Rule 1 split trigger only. The encoded length still has the final say, and receiver limits, targets and registration are unchanged."
    link: "ADR-0363-let-exchange-receivers-bound-delivery.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 memory held while encoding wide Exchange batches"
  - "reference: Trino 484 PageSplitterUtil.splitAndSerializePage"
symptoms:
  - "一条只有几十行宽字符串的查询，为什么在发送端就超过单节点内存上限？"
  - "Query exceeded per-node memory limit"
code-anchors:
  - "novarocks/execution/kernel/src/exec/operators/data_stream_sink.rs (DataStreamSinkOperator::publish_batch, split_to_target)"
  - "novarocks/execution/kernel/src/exec/chunk/output_batch.rs (SealedParts::selected_bytes)"
---

## 问题

一批数据远大于切批目标时，发送端应在编码前还是编码后决定切分，才能不让编码的临时副本随输入大小增长？

## 背景与执行事实

发送端的构建器按段追加输入。一段宽行可以远超 1 MiB 的构建目标，封批时整段进入编码。Arrow IPC 编码为正文准备一份与输入相当的暂存区，再写出一份载荷。编码期间，原输入、暂存区和载荷同时存活，都记在原查询名下。

[ADR-0363](ADR-0363-let-exchange-receivers-bound-delivery.md) 第 1 条只看编码后的长度。超限的整批编码完就被丢弃，再按行切开重新编码。这份临时占用与整批大小成正比，对最终发出的单元没有用处。

构建器在封批时已经知道所选行的准确字节数，不需要编码就能判断多数超限批次。

## 考虑过的选项

- **只按编码长度切批，成本否决。** 判断最准确，但超限批次先付出两份整批大小的临时内存。
- **编码前按已知字节切批，编码后不再检查，设计否决。** 字典展开和倾斜行会让编码结果大于估计，部分单元将越过目标。
- **编码前先按已知字节切批，编码后仍按实际长度复核，采纳。** Trino 484 在序列化前按 Page 的已知大小以 2 MiB 切开。本方案沿用这个时机，并保留 ADR-0363 对实际长度的最终判断。

## 裁决

1. **已知超限先切。** 所选行的字节数超过 2 MiB 且含多行时，按平均行宽切成连续行段，再逐段编码。切分只借用原输入的列，不复制数据。
2. **编码长度最终裁决。** 每段编码后仍核对 NRU1 长度。含多行且仍超限时继续切分并重新编码。单行直接发布。
3. **次序与身份不变。** 行序、发布许可、广播共享和先切批再编号的规则沿 ADR-0363 保留。

## 接受的妥协（诚实记录）

平均行宽不能反映倾斜。一段里集中了宽行时，仍会多编码一次。编码后因字典展开而变大的批次也是如此。单个超宽行没有可切的边界，编码时仍需要与该行大小相当的临时内存。

## 何时重新评估

若测量表明倾斜行的重复编码占发送成本的主要部分，考虑按行累计字节选择切点。若编码器可以直接写入分块载荷，重新核对是否还需要在编码前切分。
