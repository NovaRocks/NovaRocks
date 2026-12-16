---
id: ADR-0308
title: "Statement execution statistics follow original Task work"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0335
    scope: "Retire per-window and aggregate replay prepayment. Preserve the original execution statistics and terminal projection."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
partially-supersedes:
  - id: ADR-0203
    scope: "Replaces the Trino statistics placeholders and establishes the lifetime of the optional stage tree backing."
    link: "ADR-0203-client-result-presentation-and-trino-paged-delivery.md"
  - id: ADR-0217
    scope: "Refines delivery of a settled successful terminal page. The original result, cancellation, logical counts and business success authorities remain active."
    link: "ADR-0217-sole-trino-entry-and-application-owned-completion.md"
date: 2026-12-07
provenance:
  - "discussion: 2026-12-07 statement execution information and terminal statistics"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/execution/kernel/src/runtime/task_measurements.rs (TaskExecutionMeasurements)"
  - "novarocks/execution-contract/src/task_convergence.rs (TaskConvergenceReceipt)"
  - "novarocks/query/statements/src/query_control/client_lifecycle/execution_info.rs (StatementExecutionWriter)"
  - "novarocks/query/trino-http/src/registry.rs (terminal page settlement and replay)"
  - "novarocks/query/trino-http/src/paging.rs (try_stage_tree)"
---

## 问题

怎样让 Trino 客户端在分页时取得原语句的实际执行统计，并保持业务结论、远端退出和页面重放各自的时序？

## 背景与执行事实

| 作者 | 事实与身份 |
|---|---|
| BE 执行与 Connector | driver 生命周期、输入 pipeline 的位置数、实际接受的文件字节及首次接纳的 exchange 载荷。共享 I/O 由该实例计一次，profile 可以读取同一个测量。 |
| Worker | 运行统计随 `TaskStatus` 版本发布，包括逻辑终态版本。实际 Task 退出回执携带必填的终值记录，记录内逐字段保留值的存在性。 |
| FE 执行宿主 | 从原 manifest 留下真实阶段、交换边与放置。原动作指定输出计算，原协议提供已证接管、关闭与丢失。 |
| Query Application | 原客户端登记归集同一语句的各轮、各 attempt 和各 Task。节点按已证 BE 进程取并集，物理计数按完整 Task 身份归并。 |
| Trino HTTP | 交付分页快照、原错误与原完成形状。每个 token 重放已冻结的字节。 |

## 考虑过的选项

- 在 Trino 适配器用最终 Task 状态或进程级指标填统计。设计否决。终态状态可以先于实际 I/O 退出，并发语句也共享进程。
- 从所有 Task 的完整 profile 重建进度和终值。设计否决。采集的物理事实应由实际执行作者签发，profile 选择和明细截断不能决定查询统计是否成立。Trino 484 同样从 pipeline 汇总 Task 执行统计。
- 为全部终页等待完整统计。设计否决。合法失败或取消可能先于远端退出，等待会延迟原错误。Trino 484 的失败页也可在最终查询信息具备前交付。

## 裁决

1. **实际工作一次计量。** 累计值和 driver 当前状态来自原事件。运行状态快照和退出回执保有各自的版本域。重投同一事实保持值与存在性一致。只有实际退出回执提供精确终值。从未执行的已证工作填零，可能有贡献但缺证的字段省略。
2. **完整身份归集。** 已执行的替换 attempt 和辅助计算都计入原语句。业务领域独立给出 `updateCount`。输出阶段树沿原动作指定的真实输出根，从稳定的交换边顺序首访每个可达阶段。完整图继续保有共享边。
3. **成功统计沿原期限封定。** 普通读按 AGENTS 的原普通读成功条件结算。在客户端结论已确定为 `Finished` 且停止接纳新图后，成功终页才等应到回执或原观察的有效关闭。退出仍悬挂时可以用尽原有效期限的剩余时间。更早的原丢失裁决立即收口。此期限从原执行取得，`Finished` 不重新计时。它约束统计等待，端到端时延仍取决于原执行、确认和传输。
4. **错误页即时冻结。** 原外部效果和错误裁决成立后，错误页只取得当时已证字段。后到回执继续更新原执行记录，已出页按原 token 重放字节。
5. **可选树保住原结果空间。** 终页结算前预备最小信封。树以阶段数和字段界推导线性上界，一次非阻塞申请全额。获准才编码整树。额度不足时保留最小信封。回放 backing 同时受原逐窗口字节账本与同一角色的回放账本约束，后者的上界取已安装的各类结果窗口位置数与每位置字节数的乘积之和。结算后的原图随原观察退出释放，回放只保留已支付的序列化 backing，直到最后一个重放或响应体引用退出。

## 接受的妥协

一个共享阶段在协议树上只有首次到达的父边，完整依赖仍在 FE。外部客户端可以从原始 JSON 识别缺失，Trino 484 的部分 Java 数值字段会把缺失读成零。带树的页保留原结果窗口中受计量的 backing，直至最后别名退出。

## 何时重新评估

- 从原记录提供的晚到终值、完整交换边和常态算子详情见 [ADR-0312](ADR-0312-observe-query-details-from-the-original-statement.md)。
- 若实际保留压力使正常分页频繁省略阶段树，先核对原结果空间、树大小和实际别名持有期，再评估页面预算选择。
