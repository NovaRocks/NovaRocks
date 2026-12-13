---
id: ADR-0326
title: "MV source counts follow the record format"
domain: [frontend-mv]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0224
    scope: "Ruling 1 only, the u16 source occurrence count in retired P v1/v2. Other format and backend limits remain active."
    link: "ADR-0224-mv-document-capacity-comes-from-real-boundaries.md"
date: 2026-12-12
provenance:
  - "discussion: 2026-12-12 MV source counts in public view bindings and aggregate records"
code-anchors:
  - "novarocks/maintenance/mv/src/persistence/codec/binding_codec.rs (validate_binding)"
  - "novarocks/maintenance/mv/src/persistence/codec/aggregate_state.rs (validate_endpoints)"
  - "tests/sql/runner/library/src/mv_rest_document_graph/wire.rs (binding)"
---

## 问题

物化视图的来源数量受哪种记录格式约束，写入、恢复和独立验图怎样保持一致？

## 背景与执行事实

一张源表可以在 SQL 中多次出现。每次出现都有独立编号，多个编号可以共享标准刷新记录中的同一份源表快照。

| 记录 | 保存的事实 |
|---|---|
| 绑定 B v5 | 重复字段逐项保存来源，编号为 u32 |
| 结果表 S 的发布 P v3/v4 | 版本、16 字节发布身份、行数，v4 另有 T 快照。读取方结合同快照的标准刷新记录和该次发布引用的 B 还原来源 |
| 私有聚合表 T 的记录 v3 | 正数视图计算版本、可选重置身份和按来源编号保存的端点向量 |
| 历史 P v1/v2 | 记录内含 u16 来源数。独立验图器读取相应历史样本时仍核对此字段 |

## 考虑过的选项

- **设计否决**。沿用旧 P 的 65,535 项限制能简化旧程序回退，但当前 B 和 T 的重复字段没有这个计数字段，按它拒绝会使有效的现行记录无法恢复。
- **采纳**。按实际记录版本验证每个字段，现行格式的预检、写入、读取与独立验图对来源数使用相同规则。

## 裁决

1. **按格式计数**。仅在读取带有来源计数的旧格式时按该字段检查数量。当前 B、T 及预检不将来源数缩窄为 u16。
2. **按出现位置核对**。保留非空、编号可表示且唯一、来源对象及数据版本匹配的校验。增量 T 的起止向量须逐项对应，历史 P 必须读取自己的 B。
3. **按真实边界准入**。单值表示、规范编码与存储后端的约束继续按 ADR-0224 执行。这里只部分替代裁决 1 的旧 P 计数例证。

## 接受的妥协（诚实记录）

大向量仍消耗内存和解码时间。旧程序可能拒绝读取含 65,536 项或更多来源的新 B 或 T。回退前须盘点待访问的当前及历史记录并用目标版本验证可读性，不能靠截断向量或合并同表来源恢复兼容。

## 何时重新评估

记录新增显式计数字段、编号表示变化、后端出现真实约束，或测量发现来源向量导致资源管理失效时，重新评估受影响的读写路径和跨版本策略。
