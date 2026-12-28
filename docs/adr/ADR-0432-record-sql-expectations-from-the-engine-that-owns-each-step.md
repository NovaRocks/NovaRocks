---
id: ADR-0432
title: "Record SQL expectations from the engine that owns each step"
domain: [sql-test-oracles]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0210
    scope: "Rule 7: legacy blocks no longer need two agreeing reference replays, and the G10c retirement schedule ends. Rule 9: rows follow the top-level ORDER BY by default, and tolerance applies to REAL and DOUBLE only. The block format, canonical rendering, reversible reading, exact types and names, explicit order declarations and the equivalence proof of a conversion remain."
    link: "ADR-0210-sql-golden-is-canonical-rendering-of-typed-trino-results.md"
  - id: ADR-0231
    scope: "A Trino that this run only connects to is recorded by its address and self-reported version instead of an image ID."
    link: "ADR-0231-reference-inputs-declared-once-and-bound-per-run.md"
related: [ADR-0306, ADR-0323, ADR-0368]
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28, one runner for verification, recording and differential comparison"
code-anchors:
  - "tests/sql/runner/library/src/execution_plan.rs (StepPolicy, CasePlan, case_engines)"
  - "tests/sql/runner/library/src/replay.rs (CaseReplay)"
  - "tests/sql/runner/library/src/recording.rs (Recording::publish)"
  - "tests/sql/runner/library/src/difference.rs"
  - "tests/sql/runner/library/src/reference_run.rs (ReferenceRun)"
  - "tests/sql/runner/library/src/verify_profile.rs"
---

## 问题

一条 SQL 用例的预期答案由谁给出，怎样录制，两个引擎的结果不一致时又怎样判断是谁的问题？

## 背景与执行事实

[ADR-0210](ADR-0210-sql-golden-is-canonical-rendering-of-typed-trino-results.md) 规定了答案文件的写法，并把答案来源留给后续裁决。当时的录制只执行 NovaRocks，写下的是被测程序自己的输出。它能发现结果变化，不能发现一开始就错的答案。

| 事实 | 由谁给出 |
|---|---|
| 一步的行答案来自哪个引擎 | SQL 脚本中的步骤指令，默认 Trino |
| 预期错误、更新计数 | SQL 脚本，不由录制生成 |
| 计划、日志、通道等机制预期 | 作者，只在 NovaRocks 端检查 |
| 行是否按次序比较 | 产生结果的语句的顶层 `ORDER BY`，步骤或文件可以显式覆盖 |
| 参照版本 | `docker/fixture-inputs/versions.json`，或所连接服务的自报版本 |

一条脚本会建表、写入再查询。写入成败不同，后面的查询就读着不同的数据，得到的差异没有意义。只读查询没有这个影响。

## 考虑过的选项

**继续从 NovaRocks 录制，另做一次性的语料换源。** 改动少。**设计否决**，因为换源结束后新用例仍会把被测程序的输出当成答案。

**录制时把参照执行两遍，两遍一致才写入。** 能挡住部分不稳定的查询。**成本否决**。它让每次录制的时间翻倍，而两遍一致仍不证明稳定。同类系统录一遍，由作者复核差异。

**每个引擎各存一份答案文件。** 分歧一目了然。**设计否决**。两份答案都会通过各自的检查，分歧从此不再被看见。

**任何成败分歧都停止整例。** 规则最简单。**设计否决**。一条已知的只读分歧会挡住整份脚本的对照和录制。

**参照使用多节点 Trino。** 更接近生产形态。**成本否决**。答案对照不需要拓扑，单节点启动快、占用少。近似函数可能因分片数不同给出另一个合法结果。

DataFusion 的 sqllogictest 用同一个 runner 选择引擎和录制，用 `onlyif` 与 `skipif` 分开准备步骤，也只启动一个 PostgreSQL。Trino 的 Verifier 分别执行对照与被测查询，再按类型比较。这里采用同样的分工。

## 裁决

1. **来源写在步骤上。** 普通步骤的行由 Trino 给出。`@non_trino=<理由>` 和 `@skip_trino=<理由>` 的行由 NovaRocks 给出，理由必填。`@non_trino` 只改变来源，两个引擎仍都执行。
2. **录制只写自己拥有的步骤。** `--engine` 取所选步骤与该引擎写入权的交集，其他步骤的答案逐字保留。一条用例的全部所选步骤都取得答案后，整个文件一次替换。之后的清理失败另行报告，不撤回已写的答案。
3. **先报告本句，再决定是否继续。** 只读语句的分歧不影响后续语句。会改变状态的语句出现成败分歧时停止该例，只做清理，不写答案，标记不豁免这一条。超时、传输失败和取消不算 SQL 错误。
4. **三组结果各自比较。** 差分分别报告 NovaRocks 对答案、Trino 对答案、NovaRocks 对 Trino。浮点近似相等不可传递，第三组不能由前两组推出。
5. **行序由语句决定。** 有顶层 `ORDER BY` 就逐行比较，否则按多重集合比较。`@order_sensitive` 可以显式改变。窗口、聚合和子查询内部的排序不算。排序键有并列时由作者补足。
6. **只有 REAL 和 DOUBLE 有容差。** 相对误差分别按 6 位和 12 位有效数字计算。DECIMAL、整数和看起来像数字的文本精确比较。
7. **普通回归只运行 NovaRocks。** 参照只在 `record`、`diff` 和 `verify --engine trino` 需要时启动。只有不带配置对照的 NovaRocks `verify` 可以作为回归证据。
8. **转换仍要证明等价。** `--convert-legacy` 继续按 ADR-0210 核对旧答案，同时遵守上面的来源和停写规则。留存的旧格式块由语料维护者逐块处理，不再设统一的删除日期。
9. **配置对照共用同一份答案。** 每一侧都是一次完整的验证，由一条专门用例证明开关确实生效。

## 接受的妥协（诚实记录）

录制只执行一次，不能证明查询是稳定的。不稳定的答案要等后续验证失败才会暴露。

现有答案大多录自 NovaRocks，本裁决不补查它们。在逐例对照之前，这些答案只能证明结果没有变化。

连接已经启动的参照时，只知道地址和它自报的版本，不能证明镜像内容。这是为了省去重复启动而接受的。

`@non_trino` 的理由由作者填写，runner 不判断理由是否成立。两端恢复一致时，报告会提示复核标记。

## 何时重新评估

- 录制后很快失败的不稳定答案反复出现时，重新考虑录制时执行两遍。
- 单节点参照的结果与多节点在非近似函数上也不同时，重新考虑参照规模。
- 出现第三个需要对照的引擎时，重新设计步骤指令，不再为每个引擎增加一对标记。
