---
id: ADR-0426
title: "Collect join membership by task"
domain: [runtime-filter]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0391
    scope: "Rules 1 and 5 for ordinary Join collection capabilities and coverage units only. Distribution still decides which inputs are necessary."
    link: "ADR-0391-derive-runtime-filter-completion-from-join-distribution.md"
  - id: ADR-0415
    scope: "Remote notification when an ordinary broadcast replica has no artifact. Single FE authority and whole Task feedback acknowledgement remain active."
    link: "ADR-0415-deliver-runtime-filter-feedback-by-original-task.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 ordinary Join membership collection and independent projections"
code-anchors:
  - "novarocks/execution/kernel/src/runtime_filter/membership.rs (MembershipCollector)"
  - "novarocks/execution/worker/src/runtime_filter/domain/session/membership.rs (MembershipUnion)"
  - "novarocks/execution/worker/src/runtime_filter/domain/session.rs (send_terminal_to_groups)"
  - "novarocks/server/coordinator/src/runtime_filter/feedback.rs (connector_domain)"
  - "idl/novarocks/filter.proto (RuntimeFilterCollection)"
---

## 问题

普通 Join 分散在多个批次、Driver 和 Task 时，什么结果足以排除探测键，谁能决定某个消费者已经拿不到过滤器？

## 背景与执行事实

匹配关系由 Join 键和 NULL 语义决定。每个副本或分区都可能有多个构建 Driver。输入切批会改变局部重复率和编码长度，批次边界没有覆盖含义。一个分区有键 1 和 229，另一个有 500。只看前一个分区会误删 500。完整包围范围 [1, 500] 则会多读 230，由 Join 继续判断。

| 边界 | 可以据以做决定的事实 |
|---|---|
| Driver | 已求值键、已扫描行数、本地分区正常结束 |
| Worker | 打开时的分区数、路由名册中的原 Task、已接纳的结果、尚未归还的部分并集 |
| BE 消费者 | 自己的表示能力、原订阅的第一个终态 |
| FE | 指定发布者的原终态、绑定列实际能用的 Connector 谓词 |

## 考虑过的选项

- **采用跨批收集和分层取并**。参照 Trino 484 的 DynamicFilterSourceOperator 和 LocalDynamicFilterConsumer，按 Driver 保留去重集合，有序键可放宽到范围。取出部分并集再做重活。NovaRocks 已有按原 Task 寻址的 RPC，保留原身份及内容摘要就能识别重试，不需要给每个输入批编号。
- **成本否决，逐批发送再核对关闭计数**。可分散结束时的工作，但重复键随页重复编码，并将去重和缺批核对推到接收端。放大单帧仍会受切批影响。
- **设计否决，用已到的键或截断前缀做过滤**。缺失部分可能含有独有键。放弃方也无法断言其他完整副本不会送来可用产物。
- **成本否决，为每个广播接收者汇总全部失败**。能提早结束所有副本都无产物的等待，但每个订阅都要保存并追踪各个源的进度。

## 裁决

1. **按用途收集**。部署从分布和实际路由导出收集能力。普通键跨批去重，普通相等跳过 NULL，NULL 安全相等保留可匹配的 NULL。范围始终覆盖之前和后续的所有键。全部用途耗尽可放宽到 All，原 Join 和必要校验继续。内容需求、必需存在性和有序更新仍走各自的贡献协议。
2. **接纳与完整分开**。先按分区，再按原 Task 取并，取并期间释放进度锁。相同重放只确认一次，内容冲突报错。只有全部必要分量都已实际合并，才交付限制性结果。空集是显式结果，缺失保持未决，失败沿原路径处理。All 可提前结束所在并集。跨 BE 只发送封存后的 Task 结果，重试复用同一载荷。
3. **按消费者独立投影**。只有指定来源可交付 FE 反馈，整份读取和确认沿用 ADR-0415。原终态用于重放，首批等待和后续 Split 读取共用可表示的谓词。离散集放不下时，仅在比较顺序一致且端点可表示时采用包围范围。无约束终态不能代替另一条待决通道。BE 各组只用完整精确产物。广播副本对没有产物的远端组保持静默，局部结论不变。唯一汇聚方可通知远端失败。
4. **分别核算容量**。Driver 的保留量和范围扫描工作参照 Trino 484 对复制和预分区构建的区分。Task 线长按完整逻辑域计算，FE 另按原列表协议为标签和长度留空间。BE 采用实际物化格式计价。超出某个用途的容量只影响其可用精度。真实内存失败仍交原查询处理。

## 接受的妥协（诚实记录）

交付集中在构建结束时，多个可移动的部分集合和编码缓冲可能同时驻留。不同分区划分可能改变最终精度。范围会漏过不匹配的探测行。某个广播副本只有范围时，其他副本仍可帮助 BE，FE 不改选。所有副本均无产物时，远端订阅可能等到原期限。到期只结束该次等待，不能证明 SQL 超时或行过滤生效。

## 何时重新评估

- 若高并行结束时的内存重叠或取并延迟成为主要成本，重新比较按批交接和分段归并。
- 若全部广播副本均无产物的等待成为主要耗时，重新评估按源汇总失败的代价。
- 若新增消费表示、比较语义或 RPC 格式，重算精确集合与范围的用途和编码开销。
