---
id: ADR-0371
title: "Share scan payloads and freeze public predicates by use"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23, scan payload ownership and Trino 484 range encoding"
code-anchors:
  - "novarocks/server/coordinator/src/query_execution/package_reads.rs (author_read)"
  - "novarocks/execution/plan-codec/src/physical_package_v2/connector_sources.rs (visit_sources)"
  - "novarocks/connector/types/src/scan.rs (ScanPredicate)"
  - "novarocks/execution/physical-plan/src/pruning_structure.rs (PruningDomainStructure)"
  - "novarocks/connector/iceberg/src/typed_read/column_handle.rs (encode_range)"
---

## 问题

扫描条件同时参与规划、文件裁剪和逐行判断时，哪些值需要随片段发给 Worker，哪些引用可以共享一份定义？

## 背景与执行事实

| 消费方 | 输入与身份 | 使用方式 |
|---|---|---|
| FE 协商与分片枚举 | 每次读取的原条件、保证和协商结果 | 决定剩余过滤和分片选择，仍能使用完整值域 |
| 物理关系与扫描配方 | 同一片段中的扫描节点、读取 occurrence、Catalog 和列赋值 | 配方在内存中可独立持有材料。物理包已有绑定到该节点的关系 |
| Worker 绑定 | 已保证与未保证两侧的状态、列位置和类型 | 同一列多次赋值时核对首次位置。只有裁剪证明等读取端点的消费者需要完整公开域 |
| Iceberg 读取 | 私有表句柄及其选择摘要 | 解释实际读取条件，按同版规范编码核对选择 |
| SQL 执行 | 剩余表达式及其常量 | 精确判断仍需过滤的行，包括仅用于裁剪的集合条件 |

关系与配方的对应见物理包校验。编解码按定义和引用组织载荷，内存中结构相等的两份对象可以有不同地址。单点在范围代数中有两个相等的闭端点。若对每个对象和每个端点分别写值，传输成本会随重复次数增长。

## 考虑过的选项

- **按消费者冻结，采纳。** Trino 484 的 TableScanNode 省略规划期的 enforcedConstraint，Iceberg 句柄和 SQL 过滤各自保留必要条件。SortedRangeSet 可让单点两端索引同一值。NovaRocks 另有实际使用公开值域的裁剪证明，给对应侧保留完整值域可以继续核验证明。
- **协商时按预计的重复份数提前放宽，设计否决。** 估算简单，但物理包布局和剩余表达式在后续才确定。把传输布局当成放宽依据会使可完整交付的点集失去裁剪精度。
- **跨扫描按内容建立统一字典，成本否决。** 可覆盖不同扫描中重复出现的值，但需遍历载荷并维护额外的索引和身份关系。同一扫描已有可直接使用的关系绑定。
- **从私有句柄恢复公开保证，设计否决。** 可以少写公开事实，但连接器的有效条件无法证明原始 SQL 条件已经精确执行。

## 裁决

1. **按绑定共享。** 在单个片段中，配方与它绑定的物理关系引用同一份表和视图定义。每次扫描沿自身节点查找关系。保留原有 Catalog、版本、列映射和引用校验。
2. **按侧选择公开事实。** 无取值消费者时显式传递全域、空域或受限列序号及类型。需要端点时冻结该侧完整域。裁剪证明按片段、扫描、读取 occurrence 和侧索引，只有列绑定时拒绝证明。缺失事实不能解释为全域。
3. **私有表示由 Provider 管理。** Iceberg 用一个类型化值编码单点，解码核对类型后恢复两个闭端点。其他区间保留上下界与开闭，NULL 资格由外层域保存。表、分片与选择摘要使用相同的范围编码。
4. **传输与语义分别判断。** 沿用 ADR-0327 的求值与保证边界、ADR-0137 的私有格式所有权、ADR-0309 的同发布规则和 ADR-0227 的实际方法限额。编码与派发各自核算实际输入。冻结后的失败按原路径上报。

## 接受的妥协（诚实记录）

Worker 无法仅凭绑定清单重建公开端点。新增取值消费者需要同时调整冻结和消费路径。完整域与绑定清单各有一种表示，增加了协议和验证分支。私有点集与 SQL 常量仍可能各占一份，多次扫描也可能分别传输相同值。减少重复无法保证任意计划都能通过实际请求限额。选择摘要依赖同版编码，不能直接用作跨发布持久身份。

## 何时重新评估

当新增的 Worker 算法需要读取公开端点时，按其读取位置复核完整域的选择。若实测主要成本来自跨扫描或跨表达式的相同大值，再比较统一字典与现有引用的编码成本、内存和请求大小。若需要持久保存执行材料或跨发布读取摘要，先定义独立的兼容与身份契约。
