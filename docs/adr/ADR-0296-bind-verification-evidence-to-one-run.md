---
id: ADR-0296
title: "Bind verification evidence to one run"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0181
    scope: "Decision 6, content checks and rebuilding the preparation after execution"
    link: "ADR-0181-unified-development-capabilities-and-executable-provenance.md"
  - id: ADR-0186
    scope: "Decision 4, accepting evidence from outside the current run"
    link: "ADR-0186-layered-verification-and-read-only-evidence-composition.md"
  - id: ADR-0189
    scope: "Decision 4, deriving admission provenance from confirmed execution identities"
    link: "ADR-0189-merge-queue-admission-and-current-attempt-evidence.md"
partially-superseded-by:
  - id: ADR-0367
    scope: "Decisions 5 and 6 on admission and cross-run mode references"
    link: "ADR-0367-separate-pr-checks-and-manual-regression.md"
date: 2026-12-04
provenance:
  - "TST-S0 accepted design revision 6 and approved implementation plan revision 3"
code-anchors:
  - "tools/ci/verification/run_store.py (preparation and run pointers)"
  - "tools/ci/verification/cli.py (run, resume, compose)"
  - "tools/ci/test-run.py (prepare, batch)"
  - "tools/ci/verification/admission.py (check_source_start, record_membership)"
---

## 问题

怎样保留可续跑的验证结果，同时避免验证工具反复读取同一批程序和测试二进制？

## 裁决

1. 一次运行使用一份准备，并在执行前固定基线、成员、模式和设置。调用和原生结果按运行、尝试及各自执行标识关联。
2. 续跑只补本运行的固定清单。运行和最近准备的指针以原子替换写入。准备开始前登记，失败或中断也结束旧准备的使用资格。同一 worktree 一次只运行一个验证命令，源码和产物在运行期间保持稳定。
3. 来源记录 HEAD、Git porcelain、实际工具链、构建配置、Cargo 产物路径及程序自报。验证工具按路径使用程序。doctest 完成后保留原准备。
4. 开发组合只采纳本运行的观测。已观察的源码状态变化使整轮证据不适用。中断尝试仍可提供已收束的独立结果。反例、适用性、实际退出与清理义务各自保留。
5. 正式准入在原尝试开始时核对目标完整提交和空 porcelain，报告读取原尝试保存的原生清单。正式事件和启用范围沿用 ADR-0189。全量只用本运行的事实，在线继续依据实际退出与清理。
6. 额外构建模式使用独立原生入口。交付记录可引用同一源码的独立结果，普通运行按自己的固定选择结算。

## 代价与排查

新的运行会重新执行所选测试。已有未提交改动再次改变且 porcelain 不变时，源码观察无法区分两次修改。并行编辑使用不同 worktree。

从 `run.json` 查准备和来源，从 `selection.json` 查成员与设置。执行结果取自各尝试的调用、Rust 索引、SQL JSONL 和 System 原生记录。源码状态变化或准备被取代后，新开运行并留存旧材料。

## 取舍

内容寻址仍需读取、复制和管理大批二进制。以文件元数据判断能否跨运行复用，还要承担缓存和隔离规则。按运行绑定沿用 Cargo 与 nextest 的构建产物，重跑成本由所选测试承担。
