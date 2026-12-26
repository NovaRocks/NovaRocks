---
id: ADR-0397
title: "Own Exchange receive endpoints by node execution"
domain: [pipeline-execution, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0209
    scope: "Rule 7 where the Worker retention ledger closes routes and StopSender carries a refusal. Rule 3 where unregistering a route keeps its uses apart. Failure stop and waiting for the original Task stop remain."
    link: "ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md"
  - id: ADR-0311
    scope: "The Worker table that kept exact routes and their closure, and the Stop operation of Register. Credit, custody and replay remain."
    link: "ADR-0311-fund-complete-exchange-unit-byte-ranges.md"
  - id: ADR-0387
    scope: "Rule 3 where a stopped sender sends at most one stop notice. It now sends none. Waiting only for local calls remains."
    link: "ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md"
related:
  - "ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md"
  - "ADR-0378-run-worker-node-executions-with-one-writer.md"
date: 2026-12-25
provenance:
  - "PR: https://github.com/NovaRocks/NovaRocks/pull/1603"
  - "discussion: 2026-12-24 one owner for Exchange admission, credit, custody and closure"
  - "reference: Trino 2162c006a7, SqlTaskManager.getTaskResults, ClientBuffer.destroy and HttpPageBufferClient.close"
  - "reference: Databend 38d782fa13, exchange_manager.rs"
code-anchors:
  - "novarocks/execution/kernel/src/runtime/exchange/endpoint.rs (ExchangeReceiveEndpoint, EndpointClose)"
  - "novarocks/execution/kernel/src/runtime/exchange/endpoint/factory.rs (ExchangeEndpointFactory)"
  - "novarocks/worker/src/coordination/endpoints.rs (EndpointCustody, ExchangeEndpoints)"
  - "novarocks/rpc/worker/src/exchange_data_plane.rs (RpcExchangeDataPlane)"
  - "novarocks/execution/kernel/src/runtime/task/io/exchange_stream_sender.rs (ExchangeStreamSender)"
---

## 问题

一批 Exchange 数据到达时，谁判断它属于哪个 Task、还收不收？Task 结束以后，谁回答发送端的重发？

## 背景与执行事实

每个 Task 的每个输入节点有一个接收端点，全部发送者共用它的窗口。

| 参与者 | 与端点的关系 |
|---|---|
| 执行作业 | 编译时造好端点，随安装结果交出，Task 结束后关闭它 |
| 节点写者 | 登记端点，在节点关闭时封闭，在节点移除时放手。它不经手数据 |
| Exchange 源算子 | 直接持有端点，领取并消费数据 |
| 数据面 RPC | 按查询执行找到节点，再按 Task 和输入节点找到端点 |
| 授信订阅 | 每对进程一条，把端点的状态变化推给发送方 |

几件事的先后由别的机制保证。FE 看到目的端已安装才放行发送，因此端点登记必须早于安装公布。投递的答复可能丢失，发送端会用原序号和原字节重发，因此关闭后的端点仍要能回答。节点可能在 Task 编译途中关闭，因此会有迟到的端点。

## 考虑过的选项

- **进程级的路由表、接收目录和授信目录各管一段，设计否决。** 登记和撤除都要跨表对账，还要另记哪些执行已经关闭，才能拦住迟到的安装。
- **一个端点，放在内核的进程级表里，设计否决。** 查找少一级。但节点关闭时要反查属于它的端点，迟到的安装仍要靠额外的集合拦住。
- **一个端点，归节点执行所有，采用。** Trino 按 Task 找到输出缓冲，Databend 按查询找到入站通道，都是先找到所有者再找到通道。
- **关闭时等正在进行的复制，设计否决。** 可以省下最后一批白做的复制，但一次大的复制会挡住节点写者。
- **关闭后不留回答，设计否决。** Databend 和 RisingWave 如此，因为它们的连接断开就等于失败。这里的投递是单次 RPC，答复丢失后必须能重放。Trino 的缓冲销毁后同样继续回答。
- **发送端停止时通知接收端，设计否决。** 某些情况下窗口能早一点归还。但端点要多一种状态，授信、投递和 End 都要判断它，通知丢失时仍要靠关闭兜底。
- **订阅请求带上关注的流，成本否决。** 接收方可以少推无关状态，但每次增减流都要多一次往返。

## 裁决

1. **端点归节点执行，由写者登记和封闭。** 端点一次造好，不存在登记了却还不能接收的阶段。写者先登记，再公布已安装。节点已经关闭时，迟到的端点照样登记并立即停止。
2. **三种状态，由端点自己的锁裁决。** 开放时接收。正常关闭后，对名册内的一切请求回答最终状态。失败停止后一律回答失败停止。名册和发送者数量先于状态核对，身份不符或找不到端点都按未持有拒绝。端点开放时，违反契约的投递会让接收端 Task 失败。单独登记的待发数据或 `End` 违约只拒绝这次请求，因为接收端还没有丢失任何输入。
3. **结论决定怎样关闭。** Task 成功，或按需输入的 Task 被取消，是正常关闭。其余都是失败停止。节点中止会让已经正常关闭的端点也停止，节点释放不改变已登记的端点。Task 已有结论而端点还没关闭时，正常取消继续接收，失败和中止立即回答失败停止。
4. **关闭不等复制。** 复制做完后发现端点已关闭，就归还窗口、丢弃数据，不计入前缀。写者只改状态，队列由执行作业析构。
5. **关闭后只留每条流的最终状态。** 关闭时放开队列、解码材料和 Task 的内存归属。没有结论的流记为撤回，已有的消费结论不变。最终状态留到节点执行移除，由 [ADR-0373](ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md) 的进程预留覆盖。
6. **严格输入只在 Task 成功之前核对一次。** 每条严格的流都已消费完，Task 才能成功。此后结论不会再变，关闭时不再核对。
7. **发送端先关注，再登记。** 授信必须先有登记，所以不会在没人看的时候到达。流的增减只改本机的关注表，订阅只随连接重建。
8. **发送端停止不通知对端。** 它丢弃未发送的数据，取消本机调用，去掉关注，然后只等本机调用结束。接收端由自己的 Task、节点或 FE 关闭。

## 接受的妥协（诚实记录）

发送端停止后，已授给它而没有用掉的窗口要等端点关闭才归还。此时端点的 Task 已经结束、正在退出，或整条查询正在中止，不会有正常发送的流等这部分窗口。

关闭途中的那批复制会白做。每条流的最终状态要占用内存到节点执行移除，保留期可能比 Task 长几分钟。

接收方把一个发送进程的全部流状态都推过去，发送方忽略不关注的。流很多的一对进程会多传一些状态。

## 何时重新评估

- 若测量显示授信推送中无关状态占了明显的带宽或处理时间，再比较由订阅请求带上关注的流。
- 若出现接收端仍在正常接收、却有发送端单独提前停止的执行方式，重新核对窗口归还的时机。
- 若关闭后保留的流状态在进程内存中占比明显，再评估缩短节点执行的保留期。
