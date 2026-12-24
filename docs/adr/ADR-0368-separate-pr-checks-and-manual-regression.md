---
id: ADR-0368
title: "Separate PR checks and manual regression"
domain: [test-capabilities]
status: active
supersedes: [ADR-0188, ADR-0189]
superseded-by: null
partially-superseded-by:
  - id: ADR-0384
    scope: "Decision 2 on limiting PR documentation checks to committed files"
    link: "ADR-0384-rebuild-generated-references-on-pull-requests.md"
partially-supersedes:
  - id: ADR-0186
    scope: "PR admission, layer membership and disposition policy"
    link: "ADR-0186-layered-verification-and-read-only-evidence-composition.md"
  - id: ADR-0296
    scope: "Decisions 5 and 6 on admission and cross-run mode references"
    link: "ADR-0296-bind-verification-evidence-to-one-run.md"
  - id: ADR-0304
    scope: "Admission grouping and independent mode delivery in development"
    link: "ADR-0304-verify-declared-features-in-development.md"
date: 2026-12-22
provenance:
  - "discussion: 2026-12-22, PR checks, manual regression and model execution"
code-anchors:
  - ".github/workflows/admission.yml (precheck, rust-checks)"
  - "tools/ci/local-full-ci.sh (main, run_rust_batch_stage)"
  - "tools/ci/verification/models.py (execute)"
  - "tools/ci/verification/materials.py (sql_batch_errors)"
---

## 问题

发布前怎样分配开发、PR 和回归成本，同时让每个结论都能查明实际执行的成员、模式和失败？

## 背景与执行事实

开发按影响和功能选择，无法发现所有跨改动问题。PR 更新频繁，重复构建、运行整个 Workspace 和启动外部服务的成本随更新次数增长。普通 Rust 测试图能编译部分 Loom 模型，专用 Loom 构建和 Miri 另有工具链要求。一个程序编译成功无法说明对应模式已经执行。

## 考虑过的选项

- **每次 PR 都做完整回归，成本否决**。可更早发现相互影响，但需要持续提供构建资源、受信环境、数据和隔离服务。
- **拼接同源码的独立通过记录，设计否决**。节省重复运行，却无法证明当前尝试在本轮准备、环境和收尾条件下执行过这些成员。
- **开发选测、PR 工程检查和维护者手动回归，采用**。用同一套原生执行和读取逻辑，在各入口明确范围与结论。

## 裁决

1. 开发保留按影响选择的常规 Rust、其他重项与 doctest，SQL 和 System 按功能和自有输入选测。模型在影响扩张完成后移交全量。开发续跑与组合只读本运行。
2. PR 分别检查格式和工程质量，后者包括锁定元数据、依赖政策、未使用依赖和 Clippy。保留真实失败与取消。静态文档检查独立触发。依赖方向、Clippy 标准和手动公告检查沿用原政策。
3. 维护者选择提交和回归时点。手动默认执行工程、常规 Workspace、原生声明检查和默认 System、SQL。手动全量要求同一运行当前尝试的所有未暂停成员与模式。内嵌模型复用该轮程序，专用模型各自保留工具链和调用。未接通的域必须报告缺口。
4. 先按原始调用核对身份、批次、退出与清理，再决定处置和继续。默认只接受有效且匹配的登记。全量的任何原始失败均阻止通过。收集只改变普通断言失败后的派发。重分类另写派生材料，保留原件。
5. 若未来启用 PR 准入，将工程和默认合为一层，同一候选的共享检查只执行一次，沿用默认处置。重检查优先放到受信 ECS。届时保留开发、PR 准入和全量三层。执行权限与仓库规则另行决定。

## 接受的妥协（诚实记录）

跨改动问题可能延至下一次人工回归才暴露。模型验证频率随维护者安排变化，常规编译也仍会承担部分模型依赖成本。完整全量必须重新执行所有所需模式。

## 何时重新评估

当回归遗漏影响发布、受信计算资源和环境可以稳定供应，或真实测量表明逐 PR 执行默认集合的成本可接受时，复核准入时点和检查组合。
