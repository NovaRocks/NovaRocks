---
id: ADR-0396
title: "Retry Root reads within one error window, and succeed only after End is delivered"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0350
    scope: "The words in rule 5 that a normal Release needs the Root read to be sealed. It now needs End handed over by the relay and a finished Root. The other release conditions remain."
    link: "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
related:
  - "ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md"
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
  - "ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md"
  - "ADR-0393-encode-root-results-on-the-driver-and-decide-reads-in-the-channel.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-25 Root delivery, transient read failures and node release"
  - "reference: Trino 2162c006a7, HttpPageBufferClient, Backoff, StreamingDirectExchangeBuffer and PipelinedStageExecution"
code-anchors:
  - "novarocks/coordination/types/src/retry.rs (ErrorWindow)"
  - "novarocks/query/statements/src/coordination/executor/relay/read_errors.rs (ReadErrors)"
  - "novarocks/rpc/coordinator/src/reads.rs (classify_fetch_root_result_rpc_status)"
  - "novarocks/coordination/logical-execution/src/core/convergence.rs (Core::may_begin_closing)"
  - "novarocks/coordination/logical-execution/src/core/actions.rs (Core::end_handed_off)"
  - "novarocks/server/coordinator/src/coordination/writer/logical.rs (Writer)"
---

## 问题

FE 从 Root 所在的 BE 取结果。网络短暂中断时怎么恢复？查询在哪一刻算成功？失败时，关闭各节点要不要先等结果读取停下来？

## 背景与执行事实

一段逻辑执行只有一个 Root，FE 的中继同一时刻只有一个在途读取。结果按段编号。BE 对没有确认的段可以重复给出，只有被接受的回复才推进“下一段要第几号”。

| 事实 | 谁能确认 | 可以据此做什么 |
|---|---|---|
| 一次读取失败 | RPC 适配层，按观察到的情况分类 | 决定能否重取同一段。不能证明 BE 已退出 |
| End 已放进客户端队列 | 写者，动作返回时 | 记成功。之后的失败只进入清理和诊断 |
| Task 为什么失败 | 状态订阅 | 给出查询失败的原因。结果通道提前关闭本身不是原因 |
| 中继已停 | 原作业的退出 | 整段执行可以结束。不影响何时关闭节点 |

## 考虑过的选项

- **读取失败一次就结束查询，设计否决。** 报错最快。但一次连接抖动就会丢掉已经算完的结果，而重取同一段本来就是安全的。
- **由 RPC 适配层或写者重试，设计否决。** 前者让调用者无感，但会多出第二个计时者。后者让每次抖动都绕写者一圈，写者并不需要知道。Trino 也由读取端自己重试。
- **BE 离开成员表就提前结束重试，待评估。** 能更快报错。但成员过期只影响以后的放置，不能证明原进程已退出。
- **末页位置就绪时就记成功，设计否决。** 少一步。但此时 End 还没有交出，排在后面的失败到达时，客户端没有收到末页，查询却已记成功。
- **Root 提前关闭后另设 30 秒等待原因，设计否决。** 总能在限时内结束。但它比订阅的窗口短，会抢在订阅恢复之前结束查询，也会盖过稍后就到的真实原因。
- **先关好读取端并签发凭据，再关闭节点，设计否决。** 看起来次序更清楚。但凭据没有第二方核对，关闭动作一旦报错，各节点的中止都发不出去。

## 裁决

1. **暂时的失败重取同一段。** 断连、超时、暂时不可用和未知的传输错误可以重试。认证失败、违反协议、资源不足和 BE 明确的拒绝立即失败。BE 换了进程或原节点执行已不存在时，按原 BE 丢失处理，不重试。
2. **读取与状态订阅共用一份窗口规则。** 从本轮第一次失败起计时，只在失败时检查，至少失败 3 次并且窗口已满才放弃。窗口取 `query.remote-task.max-error-duration`。任何正常回复都会清零，包括“还没有数据”。状态订阅要追平或收到新的进展才清零，因为它必须补齐断开期间的状态。
3. **超时后换一条连接。** 拿到连接之后到期，就作废这一条，下次使用时重新拨号。对端明确回复的超时说明连接是活的，不作废。
4. **交出 End 之后才记成功。** 末页位置就绪时，写者先处理完这一批的其余消息和作业退出。没有失败、取消或停止，才把 End 放进客户端队列，并在同一步记成功。写者失效时仍按 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 第 5 条，以消费端的交付记录为准。
5. **结果提前关闭时，由状态订阅给出原因。** 中继停止读取，查询不能再成功。Root 已到终态却没有任何失败原因时立即失败。只有派生原因时继续等真正的原因，不设单独期限。订阅断开由它自己的窗口处理。
6. **关闭节点不等读取端。** 失败或取消时，同一步就请求中止各节点。正常收尾要求中继交出的 End 与已核对的 End 一致，并且 Root 已成功结束。成功承诺之后中继才失败的，也照常收尾，因为它不会再读到 End。关闭读取端只是停止中继，不签发凭据，也没有单独的状态。

## 接受的妥协（诚实记录）

BE 真的退出时，报错比以前晚约一个窗口，默认约 1 分钟。对端完全不响应时，加上首尾两次读取的等待，推算最长约 90 秒。重试期间，查询继续占用 FE 的结果窗口和 BE 的内存。需要更快失败时，只能把窗口调小，它同时影响任务操作和状态订阅。

派生原因之后如果一直等不到真正的原因，查询会等到语句期限或取消。这违反 BE 的契约，所以没有为它另设计时。

## 何时重新评估

若生产中 BE 退出后的等待成为主要抱怨，再评估用成员表或进程替换的证据提前结束重试。若测量显示 Root 读取与任务操作需要不同长度的窗口，再拆成两个配置。
