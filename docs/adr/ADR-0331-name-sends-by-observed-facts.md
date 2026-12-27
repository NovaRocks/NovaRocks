---
id: ADR-0331
title: "Name sends and publication outcomes by the facts each component observes"
domain: [architecture-vocabulary]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0352
    scope: "Connector calls use connector_call_started. The separation of dispatch, invocation, sends and outcomes remains active."
    link: "ADR-0352-name-node-execution-connector-bindings-and-operators.md"
date: 2026-12-15
provenance:
  - "discussion: 2026-12-15 区分内部工作分派、外部请求和发布证据"
code-anchors:
  - "novarocks/coordination/attempt/src/dispatch.rs (OperationSendQueue)"
  - "novarocks/server/coordinator/src/rpc/transport/dispatch.rs (RpcSubmission)"
  - "novarocks/server/coordinator/src/dml/attempt.rs (DmlPublicationPhase)"
  - "novarocks/connector/iceberg/src/commit/attempt/observation/send.rs (mark_send_start)"
  - "novarocks/state-store/api/src/attempt.rs (WriteAttempt::mark_write_possible)"
---

## 问题

操作经过本地分派、排队、调用和发送时，每一层可以根据自己掌握的事实给状态和观测起什么名字？

## 背景与执行事实

一个请求可能在任意两步之间失败。下表各行属于不同路径，不能拼成一条所有操作都经过的状态机。

| 观察位置 | 可以确认的事实 | 仍需另外核实 |
|---|---|---|
| FE 的 DispatchExecutor | 按 ADR-0317 分派语句工作 | 具体操作是否已入队 |
| OperationSendQueue | 根据操作选择目标和车道，产出同一代的批次 | 宿主是否接手、通道是否提交 |
| RpcSubmission | 调用本地通道后通知提交 | 字节是否写出、BE 是否接受 |
| Exchange 发送计数 | 传给传输前累计单元与字节，含重发 | 接收方确认的前缀 |
| Connector 的 provider_call_started | 已进入 Provider 工厂，参数仍可被拒绝 | 是否发起 catalog 请求 |
| StateStore 的 mark_write_possible | 后续动作可能留下持久痕迹 | 原事务结论和实际退出 |
| Iceberg 的 catalog_send_started | 原 journal 已登记发送开始，后续通知仍可能失败 | 原请求的发送证据和发布结论 |

写 Session 的 finish 调用得到明确拒绝时，FE 可直接从 initial 结算为已知未提交。未调用 finish 就中止也可以得到同一终态。反过来，FE 可以先登记发布可能性，随后以 NoOp 结束。

## 考虑过的选项

- **统一称 Dispatch 或统一称 Send（设计否决）。** 两者都方便搜索，却把内部职责和可能发生的外部效果混在一起，尤其容易把准备成功误读为已发送。
- **从阶段还原所有调用次数（设计否决）。** 省去调用点观察的代价，但同一阶段有不同调用历史。
- **按事实命名（采用）。** Trino 484 用 DispatchManager 分派查询，HttpRemoteTask 另行发送更新和安排取消。沿用这种职责区分，发布证据由具体协议解释。

## 裁决

1. **内部工作按动作命名。** 本条补充 ADR-0297。语句分派、本地工作分派与实现选择可用 Dispatch，选择目标用 Routing。交接只说明原工作转移给下一方。具体请求使用带领域名的 Send，明确区分排队、开始、结清。只有经复核确需保留的发送上限才采用 task-send-… 名称。
2. **结论跟随原请求。** 依 ADR-0328 区分普通与控制发送，依 ADR-0329 区分同一操作的重发与重新计算。新一代明确未发不能消除上一代未知。缺少开始记录也不能授权清理。已知未提交时按原权限清理，已应用或未知时保留相应对象。
3. **观测只陈述所见。** FE 阶段表示结算前登记状态。证明调用次数须读取原 Session 的调用点。管理活动进入执行期可包含本地操作。恢复证据中的冻结事实可以在预检生成，依 ADR-0234 按版本解码，仍由原 journal 核验。

## 接受的妥协（诚实记录）

同一业务操作在多个组件中有不同名称。排障时须沿操作身份对照各处证据，监控查询和管理读者也要随版本切换。保留低基数阶段指标，生产监控无法据此还原单条语句的调用次数。开发验证只有在原语句已绑定、已结算且观察获授权时才能取得该次数。

## 何时重新评估

若协议引入可跨进程恢复的提交凭证，重新核对凭证能证明的效果和清理权。若生产排障需要逐语句计数，先评估现有调用点的观察成本、权限和基数。传输或宿主更换时重查本地提交回调发生的位置及其可证明的范围。
