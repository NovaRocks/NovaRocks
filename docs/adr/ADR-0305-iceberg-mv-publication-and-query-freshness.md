---
id: ADR-0305
title: "Iceberg materialized views publish standard freshness with their results"
domain: [frontend-mv, provider-spi, catalog]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0450
    scope: "Replace storage dependencies and snapshot lookup. Keep paired publication and result counts."
    link: "ADR-0450-publish-materialized-view-inputs-by-occurrence.md"
  - id: ADR-0430
    scope: "Omitted grace, dependency freshness and time. Keep paired publication and result counts."
    link: "ADR-0430-choose-materialized-view-refreshes-from-current-inputs.md"
partially-supersedes:
  - id: ADR-0294
    scope: "The definition digest in rules 1–3, the definition revision bound by private documents, and eligibility for serving a published result."
    link: "ADR-0294-iceberg-materialized-views-bind-public-definitions-to-private-storage.md"
date: 2026-12-05
provenance:
  - "Discussion: 2026-12-05, Iceberg materialized view publication and freshness"
code-anchors:
  - "novarocks/connector/iceberg/src/document_storage/refresh_state.rs"
  - "novarocks/maintenance/mv/src/persistence/resolution.rs"
  - "novarocks/maintenance/mv/src/freshness.rs"
  - "novarocks/sql/planner/src/optimizer/mv_read_consistency.rs"
---

## 问题

Iceberg 物化视图怎样证明结果表包含哪次计算的结果，以及本条语句可以使用这份结果吗？

## 背景与执行事实

| 对象 | 拥有的事实 |
|---|---|
| 公开视图 V | 当前定义版本、存储表指针、宽限和过时行为 |
| 结果表 S | 实际可扫描快照、适用发布的标准 `refresh-state` 和私有 P |
| 私有绑定 B | 每个来源出现位置、实际字段和输出布局。历史 P 引用自己的 B |
| 私有聚合表 T | 某次计算的状态、代际、来源和所用的 V 版本 |

S 的实际扫描快照与证明载体可以不同。单纯整理文件的 `replace` 保持行内容。FE 需要从原语句固定的快照观察父链，找到适用记录，再核对定义、源端点和实际输出。

## 考虑过的选项

- 在私有 P 重复保存版本、来源和时间，读者另选一份记录作权威。两份水位可能独立推进，外部读者无法判断哪份说明实际结果。设计否决。
- 定义内容摘要作为跨引擎身份。接收方必须复刻 NovaRocks 的类型与规范化算法，列注释及跨引擎版本的差异也需要另外解释。采用通用版本号，并由私有绑定继续核对物理可服务性。设计否决。
- 每个改写子树自行决定是否接受旧结果。相同逻辑读取可能在多个分支使用不同端点，最终结果没有一致的来源。设计否决。

## 裁决

1. **发布与数据同提交。** Provider 将标准状态和私有 P 附着在完整结果的快照上。全量事务只有最终 append 携带发布，T 只携带自己的状态记录。未知结果依本笔操作、准确父头和已冻结见证核实。
2. **保留扫描点和记录载体。** 读者从固定快照出发，只跨过无发布的纯整理；原生 S 还核对同载体的 P、其 B 与根约束。普通 REFRESH 遇到损坏保留错误，显式重建必须独立证明归属、布局和原父头。
3. **由原语句选取读法。** FE 在原语句的开始时刻比较宽限。发布核验沿下游记录的历史端点逐层取得证据，实际点名读取时才应用该对象的过时策略。透明改写只接收 V 版本相符的合格候选，优化器核对整份选中计划内同一逻辑读取的端点。
4. **先核原恢复义务。** Pending 保留实际扫描基准及发布载体，还保留原 V、原源窗口与刷新起点。T 精确随 P 接续时采用该发布的状态证明，独立领先 T 需证明当前计算版本。列注释承接由该笔 V 写入的实际模板与已确认版本授权。
5. **命令行数随原提交结算。** P 保存发布后的结果总行数；客户端收到本语句确认写入的行数。分区替换按受保护旧切片的可见移除数与新切片写入数计算。

## 接受的妥协

V 和 S 各自提交。列注释后的承接可能遇到竞争，下一次刷新按实际记录的版本选择重算。新版私有格式要求部署前清理旧版本创建的 MV。

## 何时重新评估

Iceberg 发布标准更新时复核字段语义和历史查找。若 REST 支持以可验证方式原子更新 V 和 S，重新评估承接步骤。跨引擎互写另需共同的原操作归属和私有状态契约。
