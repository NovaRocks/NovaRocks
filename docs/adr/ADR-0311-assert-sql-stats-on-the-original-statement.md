---
id: ADR-0311
title: "Assert SQL statistics on the original statement"
domain: [sql-test-oracles, test-capabilities]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0306
    scope: "Evidence source for execution facts proved by the statement terminal page."
    link: "ADR-0306-resolve-sql-execution-conditions-per-case.md"
date: 2026-12-08
provenance:
  - "Discussion: 2026-12-08, per-statement assertions and equivalent evidence migration"
code-anchors:
  - "tests/trino-client/src/statement.rs (Page)"
  - "tests/sql/runner/library/src/statement_stats.rs (verify)"
  - "tests/sql/runner/library/src/case_conditions.rs (CaseRequirements)"
---

## 问题

SQL 用例怎样在多个语句并发执行时证明一条语句实际做过的工作？

## 背景与执行事实

| 事实 | 来源与作用域 |
|---|---|
| 语句已证明的计数 | Trino query id 对应且没有 `nextUri` 的页。成功页取封定值，错误页取当时已证明的值。见 [ADR-0308](ADR-0308-statement-execution-statistics-follow-original-task-work.md)。 |
| 阶段计数 | 同一输出 attempt 的可见阶段树。阶段的 `nodes` 计确认接管 Task 的 BE，`processedRows` 计全阶段输入行。 |
| 指定发送边、逐 Task 与故障事件 | 原作者记录的进程事件或能够证明同一性质的具名明细。进程日志窗口按 [ADR-0306](ADR-0306-resolve-sql-execution-conditions-per-case.md) 获得独占。 |
| reader 批与 Arrow 载体 | 原 reader、Provider 和执行消费方的类型化结果。SQL 查询仍验证结果类型、值和行数。 |

## 考虑过的选项

- 继续按进程日志窗口断言全部执行事实。成本否决。日志能表达具体事件，但只问一条语句的计数也会占用整个集群，还须维护原事件的文本载荷。
- 保存整份统计为 golden。设计否决。阶段编号、调度与时间依赖本次执行，golden 需要可以长期复现的预期。
- 由语句详情统一覆盖阶段边与 Task。待评估。按 query id 关联具名细节可以承接更多原断言，仍需证明详情的时机、身份与保留边界。

## 裁决

1. **取同一句终页。** 测试客户端把最后一页的原始 `stats` 和 query id 交给 runner。缺页、缺字段和真零各自保留。预期错误先按原 SQL 错误校验，再读取该错误终页已证明的字段。统计失败直接结束当前步骤。
2. **按原作用域比较。** `@statement_stats` 检查查询级字段。`@statement_stage_exists` 在 `rootStage.subStages` 的后代中逐个寻找一个同时满足整条指令的阶段。每条指令各自求值。以 `nodes>=2,processedRows>0` 为例，至少两个 BE 已接管该阶段的 Task，阶段总输入至少一行。同一台 BE 处理全部行也满足条件。
3. **逐项承接原性质。** 语句计数能够证明的性质由终页承接。执行内部政策由原 owner 的 Rust 测试验证。要证明特定 exchange 的事件、逐 BE 工作或故障过程，保留能够准确识别这些事实的证据与原隔离，直到等价证据通过。
4. **独占由实际要求派生。** 两种统计断言的 `nodes` 下界参与逐例最少 BE 推导。仅有语句统计时，步骤可以使用普通池或外部 Trino 端点。角色重启、故障动作、suite 条件和剩余的进程日志窗口继续按各自要求调度。

## 接受的妥协

错误终页只含当时已证明的值，要求更晚终值的用例继续使用现有证据。匿名阶段谓词可验证分布式参与和阶段输入的合计情况，具体计划边和每台 BE 的实际工作仍需原事件。进程范围的剩余断言继续消耗独占窗口。

## 何时重新评估

- 当同一 query id 的详情可以表达完整阶段图、具名边、逐 Task 或晚到终值时，逐条核对等价性后重算独占。
- 当某类剩余进程断言只有在独占下才能成立，且其运行成本持续影响验证时，先明确需要保留的事件身份和观察时机，再选择能证明该性质的最低层入口。
