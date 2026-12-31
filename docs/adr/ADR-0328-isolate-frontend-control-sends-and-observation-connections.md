---
id: ADR-0328
title: "Isolate frontend control sends and observation connections"
domain: [distributed-query-lifecycle, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0350
    scope: "Fixed long subscription group size and ticket-only cleanup. Preserve separate connections, control progress and original send history."
    link: "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
  - id: ADR-0335
    scope: "Remove ordinary joint prepayment and BE control slot gates. Preserve control progress and separate observation connections."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
partially-supersedes:
  - id: ADR-0227
    scope: "Rule 6 advance reply pricing for FE control sends only. Keep ordinary reply layout checks and rule 4."
    link: "ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md"
  - id: ADR-0230
    scope: "FE prepayment per control or observation send. Ordinary admission, attempt decisions and custody through actual exit remain active."
    link: "ADR-0230-frontend-attempt-decisions-and-transport-custody.md"
date: 2026-12-15
provenance:
  - "discussion: 2026-12-14 FE control RPC admission and observation transport"
related:
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
code-anchors:
  - "novarocks/coordination/attempt/src/effect.rs (requires_control_progress)"
  - "novarocks/server/coordinator/src/task_execution/send/job.rs (SendJob::prepare)"
  - "novarocks/rpc/coordinator/src/transport.rs (channel)"
---

## 问题

FE 如何在普通工作等待资源时发出收尾操作，如何让状态订阅和短读独立推进，并在发送被本地拒绝时正确清理已有的远端工作？

## 背景与执行事实

同一执行尝试可以有多台 BE 参与。每台先发票据，Establish 生效后才有可中止的参与关系。每个操作可以有多次物理发送。一次发送确定没有提交，不能排除更早一次已经生效。FE 的纯核心决定顺序、重放与中止，宿主（[现行 FE 写者与作业](ADR-0370-run-each-logical-execution-with-one-writer.md)）执行交接并保管实际调用、回执和退出。

| 操作 | FE 发送资格与物理连接 |
|---|---|
| Acquire、Establish、Create、推进参与域、普通或混合 Update | 每代沿原联合准入，保留原请求和回复布局责任 |
| 续租、Cancel、Quiesce、Abort、Release、纯关闭 Update | 走 LifecycleControl，不为发送申请联合额度 |
| SubscribeTaskStatus | 复用状态订阅专用连接，按参与关系与修订号续接 |
| GetFinalTaskInfo、GetTaskInfo、FetchTaskDynamicFilters | 三种短读共用独立的短连接组，保持同一 Observation 端点和方法身份 |

HTTP/2 以连接为单位限制并发流。一个持续推送的响应占用一条流。克隆同一通道仍共享这个限制。换代时旧流可能还在交付最后一批状态，稳态槽数无法推导同时在线的认证连接数。

## 考虑过的选项

- **所有发送都先向同一账本预付，设计否决。** 便于统一计量，但普通工作调整绑定时，连终止它的操作也会被同一条件挡住。回复布局报价本身不提供物理内存保证。
- **共用连接且在满时直接返回忙，设计否决。** 可以节省连接，却会把长订阅占满流变成短读失败。调用方还可能把暂时拥塞当作尝试失败。
- **改成逐 Task 有限等待轮询，成本否决。** Trino 的 ContinuousTaskStatusFetcher 限制单次等待。这里已有 ADR-0315 的参与级订阅与修订覆盖，改轮询会增加请求并重做续接协议。
- **分离长短连接，沿真实资源等待，采纳。** 保留原长组的复用方式，两个短方法共用一个独立槽，足以隔离长流。Impala 通过控制服务线程与入口队列约束实际工作。这里同样保留 BE 的真实入口限制，FE 只移除妨碍收尾的预付要求。

## 裁决

1. **按操作分流。** 以 requires_control_progress 判定。只有域非空且全为 CloseExchangeDestination 的 Update 才属控制。保持混合操作完整和同一操作顺序。
2. **免预付，保留交接。** FE 控制和观察发送不按代预留队列、申请联合准入或预报回复布局。原身份、方法限长、解码检查、实际持有与退出继续生效。普通发送保留 ADR-0227 的布局规则。ADR-0161 的 BE 准入、Worker 预付、Root 结果和 Exchange 保护继续生效。
3. **按历史清理。** 正常本地拒绝只向所属查询交付一次原原因。已建立或不能排除建立生效的参与关系仍按协议中止。仅有票据且能排除建立生效时让票据到期。账目损坏等基础设施错误仍沿原健康路径处理。
4. **原期限与原代次。** 按准确进程、端点、连接组、槽和代次协调冷拨号。共享同次结果，同步区外拨号。旧代不得覆盖或驱逐新代。认证允许新旧连接重叠，仍核对原进程、端点与通信类。
5. **以实际提交为界。** 传输就绪等待可撤回，沿原期限执行。取得本地位置不证明对端已开流。提交后失去回复保留未知效果，停止等待不证明远端已经退出。

## 接受的妥协（诚实记录）

短读首次使用会多建连接。换代期间旧响应继续占用流和描述符。移除 FE 预付也放弃了这部分逐次报价的可见性。握手、真实流容量、网络和 BE 入口仍可能限制进度。短读之间仍会竞争，普通工作饱和时没有端到端必达保证。

## 何时重新评估

若参与级订阅失去复用收益，或协议改为天然支持逐 Task 续接，再比较轮询的请求量与常驻流成本。若实测短读相互阻塞、连接重叠耗尽描述符或 BE 入口持续阻断收尾，分别按短读等待、连接寿命和入口队列数据复核隔离边界。
