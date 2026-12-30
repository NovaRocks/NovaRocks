---
id: ADR-0312
title: "Observe query details from the original statement"
domain: [distributed-query-lifecycle, sql-test-oracles, resource-control]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0335
    scope: "Retire the active result allowance. Preserve original query identity, history retention and eviction."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
  - id: ADR-0401
    scope: "Only the clause in decision 2 that bounds the EXPLAIN ANALYZE cut by the diagnostic window. Keep one logical read per Task and stop version, shared by query details and EXPLAIN ANALYZE."
    link: "ADR-0401-collect-final-statistics-in-one-job-per-execution.md"
  - id: ADR-0462
    scope: "Only the clause in decision 1 that serves QueryInfo at the original infoUri. Keep the authenticated native detail, its index and its owner check."
    link: "ADR-0462-describe-client-queries-from-facts-fixed-on-the-original-statement.md"
partially-supersedes:
  - id: ADR-0217
    scope: "Replaces the history budget and expiry settings in decision 10."
    link: "ADR-0217-sole-trino-entry-and-application-owned-completion.md"
date: 2026-12-08
provenance:
  - "Discussion: TST-S4d query detail and history"
  - "Reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/execution/kernel/src/runtime/task_measurements.rs"
  - "novarocks/execution-contract/src/task_convergence.rs (FinalTaskInfoKey)"
  - "novarocks/query/statements/src/query_control/client_lifecycle/history.rs"
  - "novarocks/query/trino-http/src/query_detail.rs"
  - "tests/sql/runner/library/src/statement_detail.rs"
---

## 问题

语句并发时，客户端怎样用初始页的原链接查到这条语句的阶段、Task 和实际算子工作？错误页交付后，仍在退出的 Task 怎样补齐自己的信息？

## 裁决

1. **原链接与原身份。** SQL listener 在原 `infoUri` 上提供认证的 QueryInfo。详情和 `system.runtime.queries` 共用原 Query Application 索引和 owner 判断。输出阶段是平铺图，每个共享阶段只列一次。每张实际执行图各保留原 attempt、边、目的节点和 Task 放置。只有已证接管的 BE 计入节点数。
2. **实退版本与一次读取。** Worker 与首次实际停止回执一起冻结有界算子摘要，键为完整 Task 身份和该回执的版本。FE 收到实际停止回执时安排该 Task 的一次逻辑读取。同一份摘要供普通详情和 EXPLAIN ANALYZE 使用。失败页即时冻结，成功页统计按 [ADR-0308](ADR-0308-statement-execution-statistics-follow-original-task-work.md) 的原等待条件结算。摘要的读取可晚于分页终态。EXPLAIN ANALYZE 的诊断截面受原期限约束，此后的同源事实仍可到达详情。
3. **按实际事件合计。** 扫描作者在原 driver 统计输出位置数，reader 作者按成功安装和实际退出返回分别累计 `readerOpens`、`readerCloses`，多播 sink 仅按成功发布的非空单元累计 `rowsPublished`，remote source 按接纳的数据单元累计 `receivedRows`。计数分别用次数或行数。共享 I/O 实例只计一次。精确合计要求全部可能贡献者，单 Task 正值可独立用于存在性断言。缺项、截断、已证零和历史资源拒绝分别投影。
4. **按原结算留存。** 活动语句使用原执行与结果预算，新增明细按可选诊断计量。Query Application 在历史服务账户下保留已结束记录的索引、必要摘要及可选细节，先获得共享数据的历史归属，再交还活动预算。默认按 Trino 484 的条数和最小到龄策略裁剪。超数的已定稿阶段可永久裁去重明细，整条记录仅在超数且到龄时由正常维护移除。`pruned=true` 也可作为一次读取的裁剪选项。
5. **放弃与退款。** 结算转存完整记录失败时尝试最小记录，后者仍可查并标记 `storageUnavailable`。完全未留存、已过期或经收缩移除的 ID 统一返回 410。FE 按完全未留存和主动收缩移除分别累计次数。历史 owner 公开版本化的可逐出下界和直接收缩入口，按实际资金域退款结算。`GET` 持有已取到的版本以及独立支付的响应字节，最后一个引用退出才归还相应容量。在 MEM-1 M08b 接通前，收缩由测试直接调用历史 owner。

## 接受的妥协

服务可以在保住语句结论的同时放弃可选历史证据。Trino 484 的标准字段采用原作用域及单位。多轮执行、具名整数指标和明确的缺证范围由 `nova` 扩展表达。完整结果证明继续依赖 SQL golden，进程故障事件及无法用同源事实替换的断言继续按其原条件取证。

## 何时重新评估

MEM-1 M08b 接入本地内存回收轮次后，用真正的 FE 申请压力验证收缩、原申请续办和跨域实际退款。新增算子指标时，先由实际事件的 owner 确定计数边界、单位和可证明的零值。
