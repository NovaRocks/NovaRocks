---
id: ADR-0306
title: "Resolve SQL execution conditions per case"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0300
    scope: "Suite-level SQL input preparation and execution eligibility."
    link: "ADR-0300-declare-functional-test-membership-at-native-owners.md"
  - id: ADR-0304
    scope: "Suite-level SQL fixture preparation and the granularity of batch confirmation."
    link: "ADR-0304-verify-declared-features-in-development.md"
partially-superseded-by:
  - id: ADR-0311
    scope: "Evidence source for execution facts proved by the statement terminal page."
    link: "ADR-0311-assert-sql-stats-on-the-original-statement.md"
  - id: ADR-0323
    scope: "Fixture selection in rule 3."
    link: "ADR-0323-consume-documented-sql-fixture-inputs.md"
date: 2026-12-06
provenance:
  - "Discussion: 2026-12-06, per-case SQL conditions and batch scheduling"
code-anchors:
  - "tests/sql/runner/library/src/case_conditions.rs (CaseRequirements)"
  - "tests/sql/runner/library/src/run_variant.rs (RunVariant)"
  - "tests/sql/runner/library/src/case_schedule.rs (CaseSchedule)"
  - "tools/ci/verification/materials.py (_sql_functional_batches)"
---

## 问题

在同一次 SQL 验证中，怎样准备选中用例需要的环境，同时让用例并发执行并保护各自的断言？

## 背景与执行事实

| 事实 | 所有者 |
|---|---|
| 成员身份、功能归属和可发现性 | 原生 SQL runner。suite 提供目录和可覆盖的默认值。 |
| 拓扑、catalog、数据集和会话等静态要求 | 逐例生效的 manifest 声明。已解析的步骤补足动作和观测要求，保留来源。 |
| 实际存储、角色边界与启动配置 | 调用环境与原 launch owner。批次键包含实值 fixture 变体及 launch profile。 |
| 控制代次与并发 | 同一批的派发计划先排普通成员，再排独占成员。控制授权沿该顺序绑定原角色代次。 |
| 结果与实际退出 | 成员、批次、集群和 fixture 分别发布原生证据。CI 核对冻结选择和原生收束。 |

## 考虑过的选项

- 以 suite 名为环境策略。维护入口直接复用目录。设计否决，目录移动和选择同一 suite 的子集都会改变用例实际取得的资源。
- 在整个调用中串行执行。写入和全局观测都能取得集群的独占窗口。成本否决，独立用例也须等待无关工作结束。
- 以具名锁表达不同共享资源。待评估。现有全局进程观测和角色换代能影响批次内任何成员。较小的保护范围需要明确的资源身份与全部参与者。

## 裁决

1. **条件跟随用例。** 默认与覆盖按字段是否存在合成。选中用例携带有效条件与来源。suite 选择默认只取普通成员，显式成员由原生成员、功能或显式扩域选择，暂停原因继续可见。
2. **先验证完整选择。** 正式执行和只读预检检查同一选集。任一成员不满足调用条件时，首次副作用之前报告成员、来源和不匹配的实际设置。
3. **按实际资源分批。** 相容批次共享一次启动和所选 catalog 的并集。普通 REST 在 MinIO 上用私有 REST，在 OSS 上用共享 REST。专用 MV、准备数据集、代理和服务 hook 按实际需要区分。代理只覆盖引擎通往 REST 的地址，外部 producer 保留物理地址。原 Iceberg 写入与发布语义见 [ADR-0303](ADR-0303-iceberg-writes-through-rest-catalogs.md)。
4. **独占覆盖实际收束。** 普通成员以稳定顺序进入同一 worker 池。已启动成员及其清理退出后，逐个执行要求整集群独占的用例。角色换代、有限故障槽和全进程观察窗需要独占。已按语句归属的观察保持原作用域。取消停止派发并等待已启动工作退出。
5. **证据跟随实际调用。** 批次共享同一调用预算。CI 按成员和实际存储核对唯一的 profile、fixture 与批次，并保留真实断言、退出和清理。功能词表和同侧一次调用的义务沿用 [ADR-0300](ADR-0300-declare-functional-test-membership-at-native-owners.md) 与 [ADR-0304](ADR-0304-verify-declared-features-in-development.md)。
6. **具名 CI 组跟随用例。** 原生 manifest 为用例声明组归属。CI 传入组选项，原生选择取组、请求目录和实际资格的交集。发现、准备、执行及调用记录使用同一组选项。目录或文件移动后，当前版本使用新成员身份，历史材料按记录的源码版本解释。

## 接受的妥协

读取未绑定语句身份的日志时，整集群独占才能保护原断言。历史标签的用途尚未查清时也保留独占。一个固定拓扑和存储的调用可能依次启动多个批次，分别承担各自的专用资源成本。

## 何时重新评估

- 当原生语句证据足够表达进程窗口中的断言时，保留原验证性质并迁移取证，由同一条件推导重新决定调度。
- 当旧标签的保护对象得到确认时，核对实际动作、对象命名和清理后复核独占义务。
- 当可复现的共享资源冲突具备准确身份与完整参与者时，评估更小的隔离范围。
