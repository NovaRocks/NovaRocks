---
id: ADR-0283
title: "Bind test catalogs before FE startup"
domain: [test-fixtures]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0292
    scope: "Role-local properties replace the v3 snapshot renderer; the equivalent static listing scenario takes over the original evidence. Schema ownership and actual FE identity remain active"
    link: "ADR-0292-install-catalogs-and-credentials-per-native-role.md"
date: 2026-11-29
provenance:
  - "discussion: 2026-11-28, preconfigured test catalogs and retention of the real REST lifecycle oracle"
code-anchors:
  - "tests/cluster-harness/src/preconfigured_catalog.rs (PreconfiguredCatalogSnapshot::prepare)"
  - "tests/sql/runner/library/src/namespace_guard.rs (CatalogFacts::bind_preconfigured)"
  - "tests/sql/runner/library/src/preconfigured_catalogs.rs (ExternalFixtureProof)"
---

## 问题

共享测试 fixture 如何为 SQL 和 System 场景提供准确的 catalog 绑定，使套件按 schema 隔离并能核对真实清理范围？

## 背景与执行事实

fixture owner 同时知道物理 REST、Hadoop、HMS 或 READY 数据的来源和实际运行选集。普通 SQL 用例只需要在已选择的 catalog 中读写本次 schema。受控的动态 catalog 场景独立验证真实的 catalog DDL、发现、可见性及退出。

`PreconfiguredCatalogSnapshot::prepare` 在角色启动前生成并验证静态快照。runner 使用对应物理绑定登记 `CatalogFacts`。外部 launcher 在准备回执产生后，以实际启动的 FE 身份完成 `ExternalFixtureProof`，runner 在写入前核对最终连接目标。

## 考虑过的选项

- **每个 suite 通过 SQL 动态登记 fixture catalog，设计否决。** catalog 注册和 schema 所有权混合后，runner 要从后续 SQL 推断先前的物理绑定与清理范围。
- **合并同名 catalog 的全部物理发现域，设计否决。** 名字可以跨批次复用，故障代理、外部数据来源和权限覆盖的实际范围仍各自决定可观测行为。
- **启动时配置 fixture catalog，运行时持有准确 schema scope，采用。** fixture owner 能在写入前固定来源，suite 可以用原生 SQL 做 schema 级隔离。

## 裁决

1. **启动绑定。** 实际选集决定 catalog 目的和物理来源。fixture owner 成对准备静态快照与 runner 清理所需的归属事实，按物理发现域和角色需求组织启动批次。
2. **准确的操作范围。** 以实际物理绑定及当前 hook 或 case 的 scope 核对 schema 操作，自动 reset 和收尾同样使用该授权。READY 数据沿原只读契约消费。
3. **验证实际 FE 身份。** 外部 launcher 记录它启动的 FE，runner 沿最终地址读取并核对 coordinator 身份，然后才允许 fixture 或业务写入。
4. **独立的生命周期证明。** 静态重启以同一快照与实际进程更替取证。原动态 real REST listing 保留原角色、触发、计数、并发、时钟、后续 SQL 和独立清理断言。替代场景具备等价的原生拓扑证据后才退役旧入口。

## 接受的妥协（诚实记录）

fixture 暂时生成现有静态快照格式。物理发现域不同的套件可能分别启动角色，增加少量启动成本，换取各批次明确的 catalog、权限和清理范围。静态装配与动态生命周期各有独立的真实测试成本。

## 何时重新评估

正式 catalog 文件与角色本地凭据接替当前快照格式时，重审 fixture 的渲染入口和输入证据。若替换动态 real REST 场景，用同等原生 1FE+3BE 拓扑核对附着零枚举、零元数据加载与零变更，以及后续 SQL 的准确计数、并发约束、独立余量、原时钟和实际退出后，再决定旧入口退役。
