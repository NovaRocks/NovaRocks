---
id: ADR-0453
title: "Bind Iceberg row changes to the target format and match occurrences"
domain: [provider-spi, frontend-dml]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0219
    scope: "UPDATE and MERGE version admission and inherited sequence numbers on unallocated files"
    link: "ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md"
  - id: ADR-0233
    scope: "Minimum format version for row changes and the V2 position delete branch"
    link: "ADR-0233-iceberg-mor-only-and-provider-owned-write-validation.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Iceberg row changes and Trino 484 migration"
code-anchors:
  - "novarocks/connector/iceberg/src/commit/validation.rs (row_mutation_strategy_from_metadata)"
  - "novarocks/connector/iceberg/src/commit/model/protocol.rs (requires_target_branch)"
  - "novarocks/connector/iceberg/src/commit/write_stack/flavor.rs (plan_merge_on_read_branches)"
  - "novarocks/connector/iceberg/src/row_lineage_synth.rs (synthesize_last_updated_sequence_number)"
  - "novarocks/sql/planner/src/planning/dml.rs (DmlMatchLayout)"
---

## 问题

如何在同一条 UPDATE 或 MERGE 中按 Iceberg 表版本选择删除方式、保留原行身份并准确绑定赋值？

## 背景与执行事实

旧数据文件可能使用历史分区定义。替换行可以改变分区键。旧行由文件路径和绝对位置定位，写新值要用当前分区定义。V3 表中，升级前的文件可能尚无行 ID 范围。

| 格式 | 主分支行变更 | 替换行的血统 |
|---|---|---|
| V1 | 保留追加与已证明的元数据删除，拒绝行级变更 | 无 |
| V2 | 位置删除文件和新增数据一起提交 | 无 |
| V3 | 逐文件合并删除位置，沿用部分覆盖写 DV、全覆盖移除引用的规则 | 已分配的 ID 继续使用，更新序列号继承提交时的数据序列号 |

## 考虑过的选项

- **设计否决**。要求所有更新先升 V3 可以共用一个写者，却会迫使仍有 V2 消费者的用户改变表格式。Trino 484 的 V2 行变更只需文件位置。
- **设计否决**。用保留前缀找新值可以减少传入规划器的参数，但合法用户列也可以叫 `__nr_new_amount`。同名输出不能证明它来自哪次赋值。
- **设计否决**。旧文件两列都返回 NULL 与部分读取器一致，却丢失了文件已有的数据序列号。按 Iceberg 升级规则和 Trino 484 的读取行为分别继承。

## 裁决

多子句 MERGE 的每条赋值分别记录位置。同一目标只有一份更新时继承原 ID，多份更新各获新 ID。见 [ADR-0458](ADR-0458-route-ordered-merge-actions-by-target-position.md)。

1. **目标绑定**。Connector 在写入准备和每次提交加载时要求目标是分支，允许空 main。读取和显式引用管理各走原入口。命名分支写入仍要求 V3。表 UUID、隔离级别、冲突窗口和未知结果处理沿用 [ADR-0244](ADR-0244-iceberg-row-dml-conflict-validation.md)。
2. **投影绑定**。按 Connector 签发的字段构造匹配查询。每个目标列记录旧值、更新值和插入值的投影位置。参数描述和执行读取同一布局，规划器从对应输出取列 ID。判重仍使用原位置及 MERGE 选中子句。
3. **一次发布**。原路径决定删除写者，原文件的 spec 和分区随位置交付。新增数据按当前定义分布。V2 即使替换整文件也保留位置删除语义。两路沿同一会话发布，每个逻辑动作只计一次。
4. **独立继承**。先读各列自身的非空存储值。缺失的 ID 只从已分配范围和绝对位置计算，缺失的序列号继承原文件数据序列号。MV 的快照范围检查独立保留。

## 接受的妥协（诚实记录）

标准 REST 的引用断言只比较快照号。如果最后加载之后有其他写者把分支换成指向同一快照的同名标签，目录可能接受请求。用现有 REST 1.10.1 夹具暂停四种数据提交，换成同快照标签后均观察到标签变回分支并前移，main 未动。换成不同快照标签时，四次重试均拒绝写入。跨客户端管理引用时需错开写入。V2 全覆盖的位置文件会增加后续读取成本，且读取跨该提交的变化窗口仍受删除文件限制。

## 何时重新评估

目录提供引用类型的原子断言时复核并发窗口。引入新删除表示或扩展变化读取时，复核全覆盖、历史分区和旧快照的可见结果。若格式规范统一了升级旧行的序列号解释，再核对跨引擎读回结果。
