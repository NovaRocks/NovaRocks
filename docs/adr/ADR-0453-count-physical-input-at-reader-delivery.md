---
id: ADR-0453
title: "Count physical input at reader delivery"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0416
    scope: "Reader delivery defines physical input. Retain CPU, Task observations and statement aggregation."
    link: "ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md"
related: [ADR-0427]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 physical data scan quotas and file caching"
  - "reference: Trino 484 ParquetDataSource and IcebergPageSource"
code-anchors:
  - "novarocks/connector/api/src/connector/io_bytes.rs (ConnectorIoBytesRecorder)"
  - "novarocks/storage/fs/src/read.rs (PreparedFileInput::accept)"
  - "novarocks/storage/fs/src/physical_reader/chunk_reader.rs (BoundChunkReader)"
  - "novarocks/connector/iceberg/src/typed_read/page_source_provider.rs (IcebergPreparedPageSource)"
---

## 问题

当一个文件请求经过预读、私有缓冲或共享缓存时，哪一次交付消耗语句的物理扫描额度？如何同时观察存储端实际返回的正文？

## 背景与执行事实

读者取得的范围、底层存储请求和解码后的行没有一一对应关系。预读可以先取文件尾，再补齐元数据。动态过滤可能放弃已准备的数据。缓存还可以把小请求扩展成整页。

| 事件 | 观察者 | 用途 |
|---|---|---|
| 读者新取得文件字节 | Task 的物理输入计数 | 原语句用量与资源组准入 |
| 新取得的字节来自共享缓存 | 扫描算子 | 解释命中带来的收益 |
| 独立源段成功返回，已知范围的长度校验通过 | 扫描算子 | 解释实际回源和放弃的预读 |

## 考虑过的选项

- **按读者接收计量（采纳）**。Trino 484 的 Parquet 读者按取得的输入统计读取量。保持相同读取形状时，缓存预热不改变下一条语句的准入条件。
- **以回源量扣减扫描额度（设计否决）**。命中可以让相同的工作完全免费，缓存页大小也会改变冷读的额度消耗。此值适合评估存储流量。
- **按解码行大小或对整句的文件区间去重（设计否决）**。前者受投影、压缩和过滤影响，后者会吞掉独立重读和重试已经完成的工作。

## 裁决

1. **读者接收**。按需读成功时累计本次新取得的字节。整文件小缓冲首次接收计整份。保留的私有区间只消耗一次，后续补读只计缺口。独立重读重新计量。
2. **候选交接**。准备就绪只保留待接收量。解析文件尾就消费该段，补尾只计新增前缀。首批和后继数据交给读者才结算。提前取消不补记，交付后裁剪也不冲销。
3. **区分来源**。`bytesReadFromCache` 计其中来自共享缓存的部分。`bytesReadExternally` 按完成的独立源段累计，即使拼接或后续段失败也保留。两项独立显示，缺失或溢出不得推算为零。
4. **共享资格**。当前授权和文件代际都要覆盖查找、填充与回源。Iceberg 存活的不可变文件引用使用表 UUID、完整位置及原始加入快照。可复用位置绑定可靠对象版本或强条件，重开沿用原条件，条件失败按原错返回。证据不足时只读私有输入和原来源。
5. **沿用结算**。ADR-0416 的 Task 归集、语句补差及 ADR-0427 的准入、恢复和归还保持原规则。可选诊断的可用性不影响配额。

## 接受的妥协（诚实记录）

扫描量衡量文件输入，无法直接估计网络费用。私有缓冲复用和请求合并会改变实际交付的字节数。对缺少可沿用条件的对象存储，取得强条件还可能需要一次对象属性请求。放弃预读会产生回源流量，但不会消耗这部分扫描额度。

## 何时重新评估

若引入独立的存储流量预算，需重新定义传输重试与部分响应的计量边界。若读者能跨语句共享已解码数据，需为绕过文件读者的路径单独确定交付单位。
