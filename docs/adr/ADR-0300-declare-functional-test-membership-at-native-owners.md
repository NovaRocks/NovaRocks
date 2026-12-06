---
id: ADR-0300
title: "Declare functional test membership at native owners"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0306
    scope: "Suite-level SQL input preparation and execution eligibility."
    link: "ADR-0306-resolve-sql-execution-conditions-per-case.md"
date: 2026-12-04
provenance:
  - "discussion: 2026-12-04, shared functional vocabulary and native membership for SQL and System"
code-anchors:
  - "tests/functional-catalog/catalog.toml (feature vocabulary)"
  - "tests/functional-catalog/src/lib.rs (Catalog::member_violations and Selection::expand)"
  - "tests/sql/runner/library/src/suite_manifest.rs (SuiteManifest)"
  - "tests/system-test-runner/src/scenario.rs (Scenario::features)"
  - "tools/ci/functional-catalog-map.py (native declaration composition)"
---

## 问题

SQL 用例和 System 场景怎样共用可搜索、可执行的功能名，同时让各 runner 持续核对成员声明？

## 背景与执行事实

| 事实 | 所有者 |
|---|---|
| 功能 ID、描述与可选边界 | `tests/functional-catalog/catalog.toml`，由两个 runner 编入 |
| SQL 用例的功能归属 | `suite.toml` 的 `[functional].primary` 和 `[case_functions.<stem>]` |
| System 场景的功能归属 | `Scenario::features()`，参数化场景按实例返回 |
| 用例身份、执行资格、模式、拓扑、fixture、数据集 | 各自的原生 runner |
| 功能与成员的合成目录 | `functional-catalog-map.py`，读取词表和两侧的完整原生列举 |

## 考虑过的选项

- 沿用目录与自由标签。它们表达了历史组织和局部提示。设计否决，两个 runner 无法从中核对统一的功能身份，也无法保证每个成员已有明确归属。
- 按最细的可区分断言命名。选择范围精准。设计否决，成员作者需要自行穷举每条断言标签，漏标仍可通过完整性检查，词表维护也会跟随断言改写。
- 在生成目录时才检查完整性。手工刷新时能发现违规。设计否决，日常列举和执行可能在目录未刷新时遗漏成员。

## 裁决

1. 以行为领域作为选择单位。词条包含 ID、单行描述，需要区分相邻领域时加 `boundary`。点号组织名字，选择按完整 ID 匹配。成员只有一个主功能。成员含独立断言时，可把该断言所保护的领域登记为次功能。
2. SQL 用例可继承 suite 的默认主功能，逐例覆盖主功能、声明次功能。System 的 `features()` 为必需方法。取消普通 `@tags` 后，解析器只保留获准的 `test-capability:` 值和既有授权规则。
3. 两个 runner 在准备输入前校验本侧全部成员。缺少主功能、未知词条、重复主次归属和悬空的 SQL 用例覆盖均报告成员位置。真实 SQL 语料与 System 注册表的单元测试调用同一校验。
4. `--feature` 取匹配成员的并集，保留每个成员的主次命中理由，再沿现有执行路径处理资格和输入。暂停成员出现在选择结果中。已知功能在本侧为空或全部暂停时，选择结果记录原因。只有取得两侧的完整列举后，目录生成器才判断某词条两侧均无成员。

## 接受的妥协

按领域选择会一起运行若干无需单独排查的成员。一次选择仍沿用 suite 级输入准备，准备范围可能比实际运行的 SQL 用例更宽。生成功能目录需要联合准备两个 runner，涉及成员完整性的日常校验仍各自执行。

## 何时重新评估

当某领域的少量行为经常被独立修改，且一起运行的成本明显增加时，拆分该领域并复核原主次归属。当 suite 输入准备成为主要开销时，把执行条件移到消费它的原生用例声明，并保留原成员身份和选择语义。
