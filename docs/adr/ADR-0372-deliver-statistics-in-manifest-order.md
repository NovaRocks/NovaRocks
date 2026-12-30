---
id: ADR-0372
title: "Deliver aggregate statistics in requirement order and resolve identities at the coordinator"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0136
    scope: "Only the expansion of aggregate results into self-describing artifact rows and the Root transport of artifact identities."
date: 2026-12-22
provenance:
  - "discussion: 2026-12-22 statistics requirement order, shared writer channels and Root delivery"
code-anchors:
  - "novarocks/sql/planner/src/planner/distributed/write/auxiliary.rs (plan_writer_statistics)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_writer_statistics.rs (CompiledFinishStatistics, WriterStatisticsRows)"
  - "novarocks/execution/worker/src/root_statistics_codec.rs (StatisticsArtifactEncoder)"
  - "novarocks/rpc/codec/src/root_write_commit_codec.rs (WriteCommitRecordHeader)"
  - "novarocks/server/coordinator/src/query_execution/statistics.rs (StatisticsRootResultDecoder)"
  - "novarocks/server/coordinator/src/query_execution/write_result.rs (RootWriteResultDecoder)"
---

## 问题

多个写入目标共享聚合通道时，如何把每个统计结果交给提出要求的 Connector，并保留它所指的字段和统计类型？

## 背景与执行事实

[ADR-0136](ADR-0136-ordinary-aggregate-statistics-dataflow.md) 规定用普通聚合计算统计，随写统计沿原写入数据流返回，Provider 在原会话内发布。这三项继续有效。FE 在规划时已经拿到每个目标有序的统计要求清单。清单中每一项确定输入字段、类型名和要执行的聚合。调用的签名可以相同，字段身份仍然各异。

| 位置 | 顺序由谁确定 | 例子 |
|---|---|---|
| ANALYZE 清单 | 原 Connector 要求 | 字段 ID 依次为 17、3、8，序号依次为 0、1、2 |
| 写入部分和最终聚合 | 规划时按签名和同签名出现次序共享通道 | 最终批为目标号、第一份整数草图、第一份字符串草图、第二份整数草图 |
| 写入目标的统计列 | 各目标独立的清单 | 目标 0 取位置 1、2、3，目标 1 只取 2、1，末列填 NULL |

若先按字段 ID 排序再解释序号，序号 1 就会从字段 3 错配到字段 8。若看最终列是否为空来决定是否交付，未被目标要求的聚合初值也可能送到 FE。

## 考虑过的选项

- **采用按清单序号交付。** FE 保留原清单，BE 按每个目标的取列列表发出序号和正文。代价是记录必须和产生它的执行一起解释。
- **成本否决，逐项回送描述。** 单条记录可以独立解释，但计划要携带字段列表、类型名和属性，执行还要构造嵌套数组、拆行和重复编码。现有属性为空，原会话已持有同一份描述。
- **设计否决，按字段 ID 或通道号推断归属。** 这两种次序都无法表达目标独立的要求顺序。推断会让合法结果落到错误字段。
- **待评估，按目标传递稀疏列。** 可减少目标宽度相差很大时的空列扫描，需要为不同目标定义多种输出布局和对应的传输绑定。

## 裁决

Iceberg 协调端按语句绑定的目录及覆盖值独立决定统计读取和随写收集。关闭读取时仍检查绑定和授权，跳过统计缓存与文件。收集开启时，只有新建、无快照或已知零记录的表选择全部合格列，其余只延续已有不同值数的列。显式测量独立于两个开关。表桶根不收集随写统计，也不允许显式测量。

1. **身份由 FE 解释。** 原清单保留要求次序。ANALYZE 按序号查找，写入按目标号和目标内序号查找。FE 依据原要求恢复字段列表和类型名，属性为空。BE 无需了解 Connector 的产物描述。
2. **按布局选列。** ANALYZE 根按要求次序输出一行非空二进制结果。写入保留八列固定前缀，统计列数取各目标要求数的最大值。编译时绑定实际目标号列，执行准备时把最终输出槽解析成最终批的位置，包含首列目标号所占的位置。每项要求必须收到非空部分聚合，每个有要求的目标恰好输出一行。要求内的 NULL 直接失败。补齐的列共享空数组，组批按实际独立缓冲计量。
3. **传输按完整记录计数。** 固定种类的写入行只读前缀。统计行跳过补齐的 NULL 列，每份正文各写一条记录。续写保留行、列、记录内偏移，跳空列也消耗工作量。记录长度受协议的无符号 32 位长度字段约束。
4. **完整接收后才交付。** FE 核对目标和序号，保管身份与正文成功后才标记已到达。重复、未知、缺项和终帧计数不符都使本次发布失败。核对完成后，按原 Connector 接口要求的交付次序排列草稿。

## 接受的妥协（诚实记录）

原始记录无法单独说明统计对象。诊断和重放要保留同一执行的清单。共享空数组节省了缓冲，宽布局仍有列引用和逐列检查的开销。FE 仍需保管草稿的实际副本，超宽统计仍可能耗尽查询内存。

## 何时重新评估

- 若 Connector 产生只有 BE 执行时才知道的属性，或需要脱离原清单独立消费记录，重新评估逐项携带描述的收益和代价。
- 若实际多目标写入的剖析显示空列扫描或列引用长期主导收尾成本，比较稀疏输出与共用布局的内存和处理时间。
