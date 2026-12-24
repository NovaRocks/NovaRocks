---
id: ADR-0360
title: "Own RPC dials in the pool and clean up dispatched nodes"
domain: [distributed-query-lifecycle, runtime-role, cluster-membership]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0381
    scope: "Only the clause in decision 2 that lets a long subscription take a returned stream position first. Keep runtime placement and dial ownership."
    link: "ADR-0381-keep-status-subscriptions-on-fixed-connections.md"
partially-supersedes:
  - id: ADR-0355
    scope: "Decision 3 only. The pool owns initial connection work. Caller withdrawal or expiry no longer triggers another election."
    link: "ADR-0355-supervise-role-coordination-separately-from-query-execution.md"
date: 2026-12-21
provenance:
  - "discussion: 2026-12-21 FE connection ownership, runtime placement and cleanup after attempt failure"
related:
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
code-anchors:
  - "novarocks/rpc/coordinator/src/data_runtime/dial.rs (WorkerCalls::reserve_dial)"
  - "novarocks/rpc/coordinator/src/data_runtime/dial_owner.rs (DialOwner::drain_until)"
  - "novarocks/rpc/coordinator/src/transport/dial.rs (start)"
  - "novarocks/rpc/coordinator/src/data_runtime.rs (WorkerCalls::dial_executor)"
  - "novarocks/server/coordinator/src/task_execution/send/job.rs (SendJob::new, SendJob::run)"
  - "novarocks/server/coordinator/src/task_execution/closing/roster.rs (ClosingRoster::transfer)"
  - "novarocks/server/coordinator/src/coordination/supervision/takeover.rs (run)"
  - "novarocks/server/coordinator/src/task_execution/closing/resend.rs (run_node)"
---

## 问题

多个调用共用一个尚未就绪的 RPC 连接时，谁负责把它建好？如果查询执行在请求派发后失效，哪些节点还需要清理，谁来确认关闭结果？

## 背景与执行事实

一次连接可以承载不同语句和不同期限的请求。心跳也可能跟随较短的控制调用进入同一槽位。首个请求超时后，连接对其他请求仍然有用。长订阅从最后应用的修订号恢复，依赖读流和确认持续推进。普通更新和数据处理停顿时，控制调用和订阅仍需要取得运行机会。

| 对象 | 负责的事实 |
|---|---|
| 连接池的槽位和代次 | 对端进程、端点、用途及可发布的当前代。单次拨号结果可给多个等待者 |
| FE 角色的 DialOwner | 保管拨号作业的真实退出。业务客户端仅持登记能力 |
| 原发送作业 | 一次本地启动、提交事实和逐操作结果。操作 ID 与发送代合起来定位回报 |
| [FE 写者和外层监督](ADR-0370-run-each-logical-execution-with-one-writer.md) | 创建头已派发的节点、冻结的失效 Abort、已选的 Release 和原期限 |
| Worker | 接管创建、安装工作和按节点首次关闭。接管与物理退出分别观察 |

## 考虑过的选项

- **由首个调用负责拨号，其他调用在它离开后重选。设计否决。** 这能随调用释放未完成的拨号，但连续的短调用会反复消耗其他等待者的有效期，同代错误也可能反复触发连接。
- **每次普通发送在取得就绪位置后再向协调者申请启动。成本否决。** 可以少做部分无用编码。代价是占住可用流位等待一次额外往返，授权后仍可能取消。Trino 的 HttpRemoteTask 在异步发送前检查停止，RisingWave 的批调度也容许取消晚到。这里采用作业本地检查。
- **等待所有发送作业明确提交情况，再串行清理。设计否决。** 这样可减少额外的 Abort，但数据运行时停顿、报告位置被占或首个对端无响应都会阻碍其他节点停止。
- **给长订阅独立的第三套运行时。待评估。** 可以进一步隔离大帧追平，也增加线程、唤醒和停机责任。当前保留独立的连接和流位，复用角色协调调度。

## 裁决

本条只替代 [ADR-0355](ADR-0355-supervise-role-coordination-separately-from-query-execution.md) 裁决第 3 条中首拨归属与撤回后重选的规定。成员观察、公告、控制驱动、同代真实失败、换代、查询回收监督和角色期限继续有效。

1. **按槽位登记，按调用等待。** 空槽在登记时取传输层既有的 CONNECT_DEADLINE_MS，覆盖排队和真实连接。作业独立完成。调用者只消耗自己的剩余期限。等待者离开不重拨。只向原池当前代发布，失败交给原等待者，无人使用的结果回收。关闭先停止登记，由原角色按剩余时间收取作业。
2. **按用途调度。** 生命周期控制和长订阅的首拨、驱动、重连与调用作业在协调运行时。普通 Apply、短观察和 Root 数据调用在数据运行时。连接就绪后仍按原调用的期限和发送位置裁决。长订阅可以先取得归还的旧流位。
3. **一次派发，按回报结算。** 宿主在绑定成功后、交出作业前登记创建头和已选 Release。作业在物化前检查撤回和代次。提交回调只证明本地交给传输。未提交只结算本次发送，保留早先未知。失效清理所需的保守派发范围不能推导出结算来源丢失。
4. **按节点继续关闭。** 失效交付、逐节点控制和数据观察清退独立推进。attempt 失效后只有原监督者安排重试。已选 Release 先沿原回报结算，未启动或允许重试时接续该 Release。其他已派发节点可用冻结的 Abort，不必等创建发送退出。提前中止、迟到创建和交叉请求均服从 [ADR-0350](ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md) 第 2 条，首个有效决定终止该节点的新重试，原发送分别结算。
   节点清理截止 D 从首次进入清理起算，已有更早截止就沿用，只能缩短。排队、建连、退避和 RPC 共用余额，每次最多等方法上限和剩余时间中的较小值。丢回复、明确未发、入口暂满和关闭应用前超时按同一分类指数退避，重放沿用原请求和操作 ID，分配新发送代。冲突、协议错误、明确资源拒绝、OwnerFailed 和 Release 未建立停止重试。
   到 D 后停止新发送。按原入口顺序结算 D 前交入的回报，迟交的结果只作诊断，未确认的节点保留未知。已确认节点与真实退出分别取证。

## 接受的妥协（诚实记录）

最后一个等待者退出后，拨号仍可能消耗一次建连成本。通过本地检查的请求也可能晚于取消提交，甚至晚于节点中止到达。Worker 在原保留期内拦截迟到创建，全部明确未发的节点可能多收到一次幂等中止。多个节点同时清理会增加短时控制流量。真实退出仍可能晚于查询结论。

## 何时重新评估

若生产测量显示无人使用的连接持续占用出站资源，复核最后一个等待者离开时主动停止的收益。若取消后的物化和编码消耗超过持有流位等待授权的代价，重评二次授权。若大帧集中追平持续挤占健康心跳和中止调用的原期限，评估拆分订阅调度。若 Worker 的提前中止保留或 Release 重放语义改变，先复核派发与关闭的交错。
