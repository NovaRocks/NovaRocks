---
id: ADR-0347
title: "Share equality indexes per scan and pace split delivery by queue progress"
domain: [provider-spi, distributed-query-lifecycle, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0390
    scope: "Decision 6 only: the 4,096-item window, the merged estimate from queue snapshots and the wait at send time, plus the per-section item limit named in decision 4. Keep the 64 MiB window, soft thresholds and receipts that settle only their own operation."
    link: "ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md"
partially-supersedes:
  - id: ADR-0156
    scope: "Static read payload sizing only. Keep operation control and binding against admitted BE resources."
    link: "ADR-0156-connector-control-and-execution-resources.md"
  - id: ADR-0164
    scope: "Merge equality keys by batch and require readiness per application. Preserve FE membership and complete endpoints."
    link: "ADR-0164-iceberg-delete-closures-and-execution-unions.md"
  - id: ADR-0227
    scope: "Retire fixed assignment byte refusal. Keep operation batching targets, response layout and effective method limits."
    link: "ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md"
  - id: ADR-0315
    scope: "Include per-node split progress at installation and thereafter. Preserve immutable revisions, resumption and reply capacity checks."
    link: "ADR-0315-resume-task-observation-by-source-revision.md"
date: 2026-12-18
provenance:
  - "discussion: 2026-12-17 scan-scoped equality delete loading, read payloads and split delivery"
code-anchors:
  - "novarocks/connector/iceberg/src/typed_read/delete_manager/loading.rs (DeleteManager::load_sides)"
  - "novarocks/connector/iceberg/src/typed_read/delete_manager/key_storage.rs (EqualityUnion)"
  - "novarocks/rpc/codec/src/connector_read/runtime_codec.rs (quote_target)"
  - "novarocks/server/coordinator/src/query_execution/split_assignment/scheduler/target.rs (TargetScan)"
  - "novarocks/execution/kernel/src/connector/scan_queue.rs (offer_splits_checked)"
  - "idl/novarocks/service.proto (SplitProgress)"
---

## 问题

多个 split 依赖同一批等值删除文件时，怎样共享索引并保证每个端点都读到完整结果？删除描述很大时，谁决定一次能发多少、何时继续发？

## 背景与执行事实

| 层次 | 决定与依据 |
|---|---|
| FE 冻结的删除闭包 | 按表版本、分区、字段和序号确定适用成员。每个 split 自足。变化窗口分别保留 From 和 To 的完整语义。 |
| 单次扫描的 Provider | 按物理解码身份 `DecodeKey` 归并同时已知的需求。一个文件可服务多个应用，每个应用有自己的端点、适用序号和就绪结论。 |
| 等值索引 | 同桶的完整键保留最大适用删除序号。数据行按桶探测，哈希碰撞需比较完整规范值。文件数和声明长度都无法给出实际键容量。 |
| FE 投递 | 按权重放置后，同一 Task 一次只有一个在途更新。实际报文长度决定能否传输，描述展开的留存字节决定排队成本。 |
| BE 队列 | 每个 Task 的每个扫描节点独立接管、出队与关闭。ACK 结算操作，TaskStatus 按版本报告队列，二者可先后到达。 |

## 考虑过的选项

- **按扫描共享并逐批写入，采用。** Trino 484 的 Iceberg PageSourceProvider 在扫描内复用删除管理器，EqualityDeleteFilter 逐页合并，同一加载由取得执行权的线程推进。这里一次打开可能服务两个端点，分开记录应用结论才能防止一侧错误地继承另一侧的成功。
- **每个文件先保存所有解码键，成本否决。** 可以向后来出现的应用重放内存副本，但键同时驻留在文件副本和索引中。按文件独立探测又使每行探测次数随成员数增长。
- **跨扫描共享，待评估。** 自连接可能少读，但需要在 Task 之间核对读取授权、切换加载责任并决定内存归属。
- **用文件个数、文件长度或私有字节常量裁决合法性，设计否决。** 这些值推不出 Iceberg 的适用关系、实际内存或完整 RPC 大小。按粗门拒绝会丢掉本可执行的输入。
- **暂停 BE 的 Apply 等待空间，设计否决。** 这会把正常的队列等待带入 RPC 超时与未知结果重放。Trino 的 HttpRemoteTask 结合未确认项与在队权重唤醒调度。这里沿用每节点的描述留存量，能区分权重相近而删除闭包差异很大的 split。

## 裁决

1. **按应用就绪。** 每个 driver 一次启动一个新冷读，等待者共享在途加载。任一需求仍有效时继续推进，最后一个放下时请求停止，停止不缓存。按批写入后，只有相应应用完整成功才准许依赖它的 split 探测。后续失败向依赖者传播。晚到且尚未覆盖的应用从头读，不凭文件地址或最大序号就绪。
2. **按真实布局增长。** 键记录和变长值分块追加，哈希表和键块扩容按分配器实际 Layout 向原 Task 申请必需增长。未用额度退回，存储按实际释放归还。动态解码与队列沿用本 Task 的内存、期限和取消。Trino 对删除索引作事后估算，这里复用已有的增长准入，在已知超限时可省掉整块分配和复制。
3. **分开表示与优化。** 静态读与 split 按公共布局、格式、类型和真实请求上限核对。只有可选读取域可放宽或省略，保留原 SQL 过滤并约束 LIMIT。精确删除要求、写入句柄校验和不支持的格式拒绝不变。
4. **先报价再编号。** 按原目标对有序前缀计入序号、域、操作、回复上限字段和完整信封。遵守线路每段 4,096 项及方法配置。48 MiB 是多操作组批目标，超过目标的单项可独立交付。装不进有效请求的单项保留真实容量错误。已发段按原身份、序号与载荷重放，只有末段封口。
5. **按节点发布进展。** Installed 同一版起携带全部绑定节点，区分无水位和序号零。接收、出队水位单调前进，关闭丢弃不能算出队。重连可跳过中间版本，最终状态仍冻结完整进展。BE 同步接管合法的新后缀并去重。
6. **只在 FE 等窗口。** 估计占用等于已采纳的队列快照加接收水位尚未覆盖的发送项，ACK 单独结算。达到任一软阈值（4,096 项或 BE 报告的字节窗口，当前 64 MiB）时等新进展。低于两个阈值时优先发能放下的前缀，首项跨字节窗口可单发。原样重放和无新增项的封口可继续。数值沿用原队列和分段目标，避免改变常见负载的预取深度。

## 接受的妥协（诚实记录）

分区交错时保留已完成的索引可以减少重复读取，代价是多分区扫描会累积索引、末块余量及部分失败的写入，直到原持有者释放。缺少分区结束信号时切换就释放会反复冷读。每节点可能多排一项，快照滞后也可能多等一次发布。单个不可分请求和真实内存仍能使查询失败。这里没有引入落盘或跨请求拼接单个 split 的协议。

## 何时重新评估

- 采样显示新应用重复打开占主导，且有可靠的分区结束信号或可负担的暂存方式时，重评解码副本的生命周期。
- 同一 BE 上多次扫描同一张表的重复开销显著，且能说明授权和内存如何交接时，重评跨扫描共享。
- 不可分描述经常触及真实报文上限，或单项跨窗造成持续内存压力时，评估新的描述编码或成员传输协议。队列快照延迟导致持续饥饿时，先核对实际发布与采纳频率。
