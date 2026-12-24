---
id: ADR-0379
title: "Keep mutation plans in the statement and share writer preparation"
domain: [provider-spi, frontend-dml, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0024
    scope: "Statement ownership of the data mutation plan and reconciliation evidence."
    link: "ADR-0024-connector-data-mutation-contract.md"
  - id: ADR-0156
    scope: "Remove public payload quotas from the request context. Preserve BE resource admission and operation control."
    link: "ADR-0156-connector-control-and-execution-resources.md"
  - id: ADR-0271
    scope: "Ruling 4 only. The optional partition hint has its own shared budget across additions and removals."
    link: "ADR-0271-iceberg-change-window-facts-and-complete-enumeration.md"
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23, statement ownership, writer recipes and Connector payloads"
code-anchors:
  - "novarocks/server/coordinator/src/connector/data_mutation.rs (DataMutationSession)"
  - "novarocks/connector/iceberg/src/catalog_control/data_mutation.rs (reconcile)"
  - "novarocks/server/coordinator/src/query_execution/write_session.rs (writer_payload)"
  - "novarocks/execution/worker/src/compiled_writer_binding.rs (bind_compiled_writers)"
  - "novarocks/connector/iceberg/src/commit/write_stack/execution.rs (prepare_writer)"
  - "novarocks/connector/api/src/connector/read.rs (PARTITION_HINT_BYTES)"
---

## 问题

一条只写两个整数的语句可能因为表字段说明很长而无法下发。另一些变更只在 FE 执行，仍要把计划和提交证据转成字节再还原。哪些数据需要传输，哪些可以由原语句保管？响应丢失后，谁能判定提交成功？

## 背景与执行事实

- `add_files`、主分支 TRUNCATE、整分支 DELETE 和按条件提交的元数据 DELETE 都由同一语句在同一目录代次上规划和执行。Provider 的冻结对象可能引用文件清单。后续核对需要操作身份和原发送记录，已经用完的计划可以释放。
- 提交前，Iceberg 日志已有表 UUID、预期快照、完整提交标记和收尾所需的表位置。请求级缓存可能仍保有规划时的旧表。当前分支头也可能已经越过本次提交。
- 分布式写入需要把配方送到 Worker。写节点和配方都能引用包内定义。以两列各带 13 MiB 说明的表为例，重复携带写入载荷会让完整请求超过默认的 64 MiB。每个 driver 打开文件时重新解析同一 schema 还会重复分配。
- 原生请求已有完整消息上限，Worker 有准入后的查询内存管理。Connector 上下文无法预知共享对象的引用关系或最终传输长度。

## 考虑过的选项

- **按语句保管，按引用共享，采纳。** 发送前已知哪些对象留在原进程，哪些要随片段分发。按现有使用者管理生命周期可以避免重复编码。
- **按目录代次保留可重放计划，成本否决。** 需要在代次内协调并发规划、去重和退休。现有调用方只在原语句内执行一次，丢响应后只需核对。
- **提高每项字节额度，设计否决。** 另一张表仍可触发相同问题，也不能消除重复的包定义和解析。保留真实载体的表示范围和资源限制。

## 裁决

1. FE 语句会话持有不可克隆的私有计划，按值交给 Provider 执行一次。公开事实保留操作、请求、计划与状态摘要。目录代次不提供跨调用重放。确定的提交竞争仍沿原操作的重试规则处理。
2. 会话在调用前拒绝时保留确定未发送。明确拒绝保留确定未提交。调用后无法判断是否已发出的错误保留未知。未知时只允许原会话核对一次。先采纳日志中的肯定证明。仍无证明且原请求已取消或到期时停止读取。其余情况在外部效果发生后重新读取表，逐项核对表 UUID、快照 ID 与完整标记。成功后向原日志追加证明。缺少肯定证据时保留首个失败，禁止重新提交。收尾与清理分别报告。
3. 每个实际写入目标在 FE 首次使用时编码一次，每个片段自包含。同一目标的节点与配方共享一个定义。Task 只在同代次、同目标、同分支、同定义和相同完整输入布局下共享不可变准备结果。纯编译继续独立检查。每个 driver 各自取得 FileIO、凭据、物理 writer 和清理责任。
4. 写目标号受有符号 32 位关系与 Root 记录约束。会话从零连续编号，单次查询可使用子集。按实际组数核对 rewrite 完成，包括零输出组。统计按原请求顺序与字段身份交付。发布返回外部效果、收尾和清理状态。
5. 公开请求上下文负责控制和授权。私有解码依据输入长度保留格式、深度和字段关系检查。完整 RPC 和 Task 内存继续约束实际工作。MV 可选的精确分区提示沿用 64 MiB，新增与移除共享这份预算。无法完整表示时返回 `Unavailable` 并继续计算窗口和检查源文件。

## 接受的妥协（诚实记录）

多个片段仍会各自携带定义。读取句柄和读取域各自保留 schema，因此能写入的表仍可能在读取时触及请求限制。原会话丢失后无法通过同代次再次调用来恢复未知提交。诊断键容纳不下分支名时，当前分支关系记为 `NotTracked`，快照核对继续。

## 何时重新评估

出现跨语句恢复需求时，先定义持久身份、重放的调用方和退出条件。若实际请求经常受重复 schema 影响，再核对时间旅行、变更读取和普通读取各自绑定的 schema，决定能否共用定义。
