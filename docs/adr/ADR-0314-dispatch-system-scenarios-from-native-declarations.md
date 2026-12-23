---
id: ADR-0314
title: "Dispatch System scenarios from native declarations"
domain: [testing, test-fixtures, test-governance]
status: active
supersedes: []
superseded-by: null
date: 2026-12-09
provenance:
  - "Discussion: native System scenario conditions and dispatch"
code-anchors:
  - "tests/system-test-runner/src/scenario.rs (ScenarioDeclaration)"
  - "tests/system-test-runner/src/runner.rs (run_dispatch_with_reference_resolver)"
  - "tests/cluster-harness/src/reference_inputs.rs (check_static_inputs, resolve_until)"
  - "tools/ci/verification/functional.py (system_execution_selection)"
---

## 问题

同一场景经默认、功能和精确入口选择时，怎样核对同一组运行条件，并保留资源准备和实际退出的原始证据？

## 背景

System 注册的是具体实例。同一个 Rust 类型可以拥有不同的功能、输入、运行资格和观测。一次调用可能选择不同 profile 的实例。共享的 Trino 镜像、驱动和 Helm 目录由 [ADR-0231](ADR-0231-reference-inputs-declared-once-and-bound-per-run.md) 的原 builder 提供。业务 publication、凭据和 READY 的归属沿用各自的 fixture 契约。

## 考虑过的选项

- 以公开名推断 fixture 或观测。设计否决。选择身份会随行为命名演进，实际 fixture 和角色授权由实例及原 owner 决定。
- 逐成员启动前检查。设计否决。后项已知无效时，前项可能已经启动角色、申请外部资源或写入测试数据。
- 成员声明条件，原生入口冻结选集后统一检查。采用。实际 fixture 和角色会话保留原来的准备、消耗与清理。

## 裁决

1. 场景实例是身份、功能、资格、暂停、输入、fixture 和观测的作者。成员定义位置进入功能目录。共享定义和专有输入沿用 [ADR-0300](ADR-0300-declare-functional-test-membership-at-native-owners.md) 的容器与成员用途。
2. 原生入口统一解释功能和精确选择。纯精确请求按首次出现顺序去重，功能并集按原生注册顺序。固定 profile 优先，CLI 为其他成员提供回退值，同一批使用相同的实际 profile。直接点名暂停成员拒绝整次执行，功能命中暂停成员保留原因。
3. 非空选集在首次派发前对所有活动批次完成同一只读检查。角色、发布范围、业务输入和配方沿各自的 owner 核对。System 按所选成员验证现有输入，返回本轮引用或成员缺项。镜像使用实际 ID 与平台。供应与离线执行遵循 [ADR-0155](ADR-0155-fixture-provisioning-and-offline-verification.md)，SQL 沿用 [ADR-0323](ADR-0323-consume-documented-sql-fixture-inputs.md)。
4. System 正式执行先写一份调用记录，再取得参照并进入成员 setup。可在启动前判定的目标、语句和原期限沿角色会话冻结，现场快照、I/O 路径、查询身份及后继角色由原作者按实际发生的阶段绑定。记录已启动、实际结束和未派发成员，以及各自资源的收束。
5. 开发验证保留完整发现与输入选择理由，从原生投影核对并冻结活动派发参数和批次。预检、执行与继续运行使用同一份参数。手动默认和全量依 [ADR-0368](ADR-0368-separate-pr-checks-and-manual-regression.md) 分别取默认与全部活动实例，按注册顺序逐项传递已核对的引用。监督器独立记录原生退出、外层退出与进程回收。失败来源和资源收尾分别判定。历史比较仅消除 harness 已知的临时分配，保留原始配置和摘要。

## 接受的妥协

整次预检拒绝时，调用者若希望执行其中一部分，需要明确重选。只读阶段核对可以确定的固定事实，实际 I/O 和资源取得仍可能在正式执行阶段失败。

## 何时重新评估

若出现同 profile 仍不可共同运行的原生条件，先核实实际 fixture 和资源范围，再扩充批次契约和跨入口证据。
