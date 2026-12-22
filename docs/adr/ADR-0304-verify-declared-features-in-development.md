---
id: ADR-0304
title: "Verify declared features in development"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0367
    scope: "Admission grouping and independent mode delivery in development"
    link: "ADR-0367-separate-pr-checks-and-manual-regression.md"
  - id: ADR-0306
    scope: "Suite-level SQL fixture preparation and the granularity of batch confirmation."
    link: "ADR-0306-resolve-sql-execution-conditions-per-case.md"
partially-supersedes:
  - id: ADR-0186
    scope: "Decisions 2 and 4 for development SQL and System selection and evidence"
date: 2026-12-05
provenance:
  - "discussion: 2026-12-05, native functional selection, owned inputs, and current-run evidence"
code-anchors:
  - "tools/ci/verification/functional.py (resolve)"
  - "tools/ci/verification/run.py (freeze_selection and functional_preflight)"
  - "tests/functional-catalog/src/lib.rs (Selection::expand)"
---

## 问题

开发改动如何选择需要真实集群的 SQL 用例和 System 场景，同时保留发现计划范围外回归的能力？

## 背景与执行事实

SQL 验证需要真实 FE/BE、对应 catalog 和选中 suite 的输入准备。System 验证还需由每个场景收集原生结果、角色实际退出与外部资源收束。公共源码可被多个领域调用，文件路径只能表达依赖的可能性。成员及主次功能的事实由两侧 runner 按 ADR-0300 发布。

| 事实 | 所有者 |
|---|---|
| 待证明的功能 ID、`behavior` 或 `implementation`、理由 | 计划作者 |
| 改动的共享测试输入影响哪些成员及原因 | 执行者，以实际 diff 和自有输入归属核对 |
| 成员、功能、自有测试路径用途、原生执行前提 | SQL 和 System runner |
| 选择、预检、执行身份与冻结声明 | 开发验证入口 |
| 原生断言、实际批次、退出、期限及清理 | runner 与原资源 owner |
| 声明范围之外的 SQL/System 回归 | 联合全量入口，以该次实际覆盖为据 |

Workspace/Rust 仍按 Cargo owner、运行期输入、原生 `rdeps()` 和具名阶段选择。正式准入继续使用独立配置的固定常规范围与正式来源。合入后全量用原生列举维护其全部成员和模式。

## 考虑过的选项

- 对 SQL/System 沿用源码路径影响图。可自动扩大候选集，但路径命中无法核对哪些行为真正需要本次验证，碰到公共类型、协议或未映射文件就扩大到广泛的集群运行。成本否决。
- 只按成员所在目录或路径的当前属主数量选择。实现简单，但新增成员会改变容器用途，删除仍在使用的预期 golden 也可能丢失输入义务。设计否决。
- 每次开发验证执行完整默认或全量集合。覆盖稳定，但重复支付所有外部执行、准备和清理成本。成本否决。
- 用功能与原生自有输入确定开发验证，独立执行固定准入和联合全量。采用。开发反馈直接对应作者所要证明的行为和已知输入变更，回归发现另有可核对的运行范围。

## 裁决

1. **作者声明功能。** 计划以 `novarocks-verification` JSON v1 保存待证的功能 ID、类别与英文理由。没有 SQL/System 功能时填写空 `features` 与具体的 `workspace_evidence`。获批功能及理由完整保留，执行期间只允许带标记和理由的追加。
2. **按原生用途结算输入。** 每个成员发表仓库相对路径和用途。专有 `member` 输入变更直接选择其存活成员。每个改动的 `container` 写一条说明，包含路径、英文理由和全部成员、准确成员列表或空列表。由共享用途决定容器身份。用途与当前成员数量独立，删除存活成员仍消费的预期 golden 继续产生明确验证义务。
3. **按运行冻结联合选择。** 开发入口将重复的功能和精确成员选择取并集，记录各成员的全部命中理由、暂停原因及执行前提。每个声明功能须在至少一侧有活动成员。离线预览无需 fixture 配置。运行先完成两侧选中成员的只读预检，再执行原生 runner。
4. **同一次侧调用证明完整开发覆盖。** 每个有活动成员的侧只执行一次原生调用，按相容的 profile 和 fixture 分批，共享原调用预算及原有清理预留。完成要求全部选中活动成员按必需模式通过、旧资源收束，且公共进程正常退出。由同运行原始材料证明成员、相反观测、清理与实际退出。完成侧保留原结论，未完成侧在旧 owner 确认收束后整侧重跑。
5. **各职责按实证报告。** 开发组合写实际验证范围，三域均空时报告 `NO_OBLIGATIONS`。发布时将运行冻结的最终声明与获批功能、追加和容器说明核对，放入 PR 供归因。联合全量的覆盖只来自该次实际运行。准入与全量的成员、必需模式、启用范围和正式来源独立于开发声明，SQL 按 suite、System 按场景归组。

## 接受的妥协

计划作者为变更声明行为领域，执行者须解释实际触及的每个容器。同一功能下的成员可能有不同 fixture 成本，当前按原生条件分批，并在需要的套件范围准备，而精细到逐例的条件编排需后续独立设计。同侧受控取消后的整侧复跑会重复已结束前缀，以保留完整原生调用作为证据。联合全量尚无结果时，声明范围外的回归状态保持未运行。

## 何时重新评估

- 如果共享源码影响关系能稳定推导到功能且成本明显低于人工说明，重新比较路径影响选择的准确性、维护成本和集群启动负担。
- 如果相容批次的 fixture 准备仍主导执行时间，审查逐例执行条件与隔离范围。保留成员身份、自有输入、原生断言和实际退出。
- 如果完整集合的成本降至适合作为日常开发反馈，重新评估其运行频次。以实际测得的执行和收束成本决定职责范围，并保留独立准入和全量事实。
