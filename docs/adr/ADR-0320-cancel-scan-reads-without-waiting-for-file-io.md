---
id: ADR-0320
title: "Cancel scan reads without waiting for file I/O"
domain: [pipeline-execution, provider-spi, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - {id: ADR-0159-driver-polled-connector-scan-streams.md, scope: "Background file I/O registration, cancellation, failure reporting and exit"}
  - {id: ADR-0218-work-credentials-and-credentialed-entries.md, scope: "Background file reads as Task exit descendants"}
date: 2026-12-11
provenance:
  - "Discussion: 2026-12-11 Connector scan cancellation and responsibility for retained file bytes"
code-anchors:
  - "novarocks/worker/src/typed_connector_runtime/stream.rs (TypedConnectorScanStream)"
  - "novarocks/connector/iceberg/src/typed_read/page_source/stream.rs (IcebergParquetPageStream)"
  - "novarocks/storage/fs/src/range_service.rs (ObservedFileIo, RangeSlot)"
---

## 问题

Driver 何时可以结束 Connector 扫描，已经派出的文件读又由谁取消并释放资源？

## 背景与执行事实

Worker 将原 Task 的范围、取消视图、期限和内存入口交给扫描。Iceberg 为每个 split 派生独立停止令牌。文件请求绑定时冻结当前期限，持有父级停止视图，并沿原 I/O 服务使用进程和扫描槽位。

Driver 轮询页流及其准备窗口。文件服务的 range 和 stat future 持有实际 I/O 槽位、内存入口和缓冲。等待者仅通过原结果通道取得内容或失败。

## 考虑过的选项

- **成本否决。** 保留 Task、扫描、split、文件操作的登记树，为每个后台读汇总退出。它允许 Task 终态额外说明所有下层读均已退出，也使每个读需要登记、停止回调和独立观察，延迟受 I/O 执行器调度影响。Trino 的 reader 与远端 Task 分别采用 split 取消和可重试的 Task abort。
- **设计否决。** 一收到停止请求就释放文件槽位及资金。已经派出的文件读可能仍持有 backing，提前退款会破坏进程窗口和原 Task 内存计费。

## 裁决

1. **扫描关闭。** 关闭 split 时请求其令牌停止并结束 Driver 直接管理的页流。其它 split 继续使用自己的视图。Task 取消或到期时，原 Task 令牌将停止传给全部在途读。
2. **文件资源寿命。** 读 future 等待读取或取消，实际释放缓冲后交还槽位。结果已交付时 backing 由最后持有者释放。退还内存沿原 Task 作用域或节点残留完成。
3. **读失败传递。** 等待者经原结果通道接收失败，保留原分类和来源。等待者离开后，迟到的读失败进入日志。
4. **独立清理。** 提交清理持有原 resolver、预算和 writer permit，并使用独立停止令牌和期限。Driver 管理的准备退出和其它需要等待的 Task 工作继续按原协议收敛。

## 接受的妥协（诚实记录）

Task 完成后，已经派出的只读操作可能还有缓冲等待释放。文件进程窗口在实际退出前继续计入该读。查询取消后短暂的物理保留仍可从原内存统计观察。

## 何时重新评估

若生产证据显示取消导致长期占用文件槽位或原 Task 内存，先定位不响应停止的后端或执行器。新增带副作用的脱离操作时，按其外部状态与清理需要重新确定退出边界。
