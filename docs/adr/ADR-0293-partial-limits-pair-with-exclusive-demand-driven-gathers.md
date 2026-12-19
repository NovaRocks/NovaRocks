---
id: ADR-0293
title: "Partial limits pair with exclusive demand-driven gathers"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0353
    scope: "Direct port checks replace global pairing. Delivery and withdrawal remain active."
    link: "ADR-0353-check-rewrite-semantics-at-plan-construction.md"
date: 2026-12-02
provenance:
  - "discussion: 2026-12-02, partial and final unordered LIMIT"
code-anchors:
  - "novarocks/physical-plan/src/validation/limit.rs (validate_limit_pairs, validate_limit_cuts)"
  - "novarocks/sql/src/planner/distributed/build/contract_lowering.rs (append_limit_gather)"
  - "novarocks/local-compiler/src/lowering.rs (NodeKind::Limit)"
  - "novarocks/execution/src/exec/operators/limit_processor.rs (LimitProcessorFactory)"
---

## 问题

分布式无序 LIMIT 如何尽早限制每个发送 Task 的输出，同时保留全局 OFFSET、共享输入和已发生错误的语义？

## 背景与执行事实

| 作者 | 负责的契约 |
|---|---|
| SQL lowering | 在优化器选定或降级补入的普通 Gather 处检查拆分资格，冻结一次配对序号以及各端的行数。 |
| Physical Plan 与 Plan Codec | 完整图证明两个阶段的唯一配对。片段包核对本地节点与 cut。计划修订 59 显式编码三种阶段，旧修订沿既有规则拒绝。 |
| LocalCompiler 与 Execution | Single 和 Final 先在本地汇集再计数。Partial 维持输入并行度，同一 Task 中由一个工厂分配共享余额。 |
| 原 Exchange 流 | 已领取且仍有需求的数据须交付完成；准确的按需撤回释放该流待交付数据。受理的传输和 Work 各自结算实际退出。 |

## 考虑过的选项

- 只在接收端限行。采用为单点、有序或不具备直接配对资格的路径。它保留共享数据和全局语义，对可拆分路径则让发送 Task 在收到撤回前继续产出。
- 给出边添加限行或首批提示。设计否决。部分行数决定是否继续驱动上游的过滤和扫描，属于执行节点的需求。共享生产根也不能据某个出边截断其余消费者。
- 显式部分与最终阶段。采用。Trino 484 在远程 Gather 前安排 partial，Velox 在本地执行计划中保留部分阶段。NovaRocks 按 Task 内的全部 driver 计数，并在 FE 证明出边和接收输入的对应。

## 裁决

- **配对只跨一条独占的按需关系 Gather。** Partial 是发送片段的直接根，有限正上界为受检的 `K + M`，offset 为零。Final 的唯一直接孩子是同一条边的 ExchangeSource，该节点也只服务这个 Final。Final 全局跳过 `M` 行并取至多 `K` 行。单点、仅 OFFSET、零 LIMIT、上界溢出和不符合资格的路径继续使用 Single。
- **阶段同时决定分布与排序证明。** Single 和 Final 要求单点单副本并保留顺序。Partial 要求单副本，保留分布并清除排序声明。只有本地程序的直接根为 `PerInstance` LIMIT 时，发送装配才能从该根读取上界。
- **归零通知由各 driver 消费。** 工厂在临界区只分配行，首次归零后通知兄弟 driver。各 driver 在本地接收槽为空时收回上游需求，已接受的批仍经原准备，已经越过本轮控制检查的操作继续产生原结果或失败。
- **尾批由准确流的需求决定。** 持续有需求时，全部已领取数据交清后自然 End 一次。准确撤回先到时原 Exchange 释放未交数据，保持在途工作的真实退出和原失败。LIMIT 直接移交完整入选的类型化批，边界切片保留编码和原来源持有。
- **排查时对齐一次执行。** 使用同一语句的 FE 冻结版本、BE 实收包与本地计数范围、实际跨机非空 handoff 和客户端终页。零 LIMIT 的直接输入请求数由受控 driver 验证，原生终页和远端退出由实际查询验证。

## 接受的妥协（诚实记录）

每个发送 Task 都可能取满自己的上界。协调一个全局发送额度会增加跨 Task 的同步依赖。算子在收到整批后才做裁剪，因此已被请求的批仍可触发数据错误，且同时已通过控制检查的兄弟可以继续当前一轮。部分阶段只发布上界，实际刷出节奏由发送装配自己的批策略决定。

## 何时重新评估

- 新的排序归并或共享分支契约能明确证明跨阶段不丢保留行时，再评估相应阶段的放置。
- 如果高扇出的小 LIMIT 持续受每 Task 的额外输出拖累，先以实际流量、批粒度和撤回时序量化，再评估发送策略。
