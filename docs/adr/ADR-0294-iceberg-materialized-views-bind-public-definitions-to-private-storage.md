---
id: ADR-0294
title: "Iceberg materialized views bind public definitions to private storage"
domain: [frontend-mv, provider-spi, catalog]
status: active
supersedes: [ADR-0154]
partially-supersedes:
  - id: ADR-0110
    scope: "Whole-table purge of eligible MV backing storage through Iceberg REST. The original OCC, crash-only verdicts and in-table file maintenance retain their owners."
    link: "ADR-0110-lake-publication-crash-only-contract.md"
  - id: ADR-0118
    scope: "Whole-table REST purge for eligible MV backing objects using the original provider authority."
    link: "ADR-0118-iceberg-provider-private-catalog-owner.md"
partially-superseded-by:
  - id: ADR-0430
    scope: "State participation and layout changes within an owned generation. Keep object ownership and exact cleanup."
    link: "ADR-0430-choose-materialized-view-refreshes-from-current-inputs.md"
  - id: ADR-0338
    scope: "Rule 5, local MV projection and reconstruction. Public definition and private object ownership remain in force."
    link: "ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md"
  - id: ADR-0305
    scope: "Definition digest and publication eligibility in rules 1–3."
    link: "ADR-0305-iceberg-mv-publication-and-query-freshness.md"
date: 2026-12-02
provenance:
  - "UEA-7B5 design, revision 9"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog_control/catalog_mutation/materialized_views.rs"
  - "novarocks/mv-application/src/persistence/keyed_documents.rs"
  - "novarocks/frontend-application/src/mv/domain/staged_create/reset_storage.rs"
  - "novarocks/frontend-application/src/mv/domain/iceberg_refresh/private_aggregate_refresh.rs"
  - "novarocks/frontend-application/src/mv/domain/iceberg_guard/inventory.rs"
---

## 背景

Iceberg REST 将带 `storage-table` 属性的标准 view 作为 MV 的公开定义。REST 对 view 版本实行后写者胜。结果表仍由对象、主分支、schema、partition spec 和领域根围栏保护。两个对象有独立提交点，因此读者需要证明公开定义、准确结果快照和发布事实的关系。

## 裁决

1. 公开 V 持有标准 SQL 表示、列声明、默认命名空间、公开注释和 `storage-table`。Provider 用标准版本摘要里的 `novarocks.operation-id` 区分实际生成的新定义版本和列注释版本。定义摘要由准确 SQL 字节、解析环境和旧列 ID 无关的列声明生成。版本摘要与列注释独立于定义摘要。对当前版本无实质变化的更新可以无操作返回。
2. 私有结果表 S 以 `novarocks.mv` 根定位 B。新 B 绑定公开定义摘要、V UUID、准确来源、状态布局和可选非空重置代际。L/M 解释发布时的物理映射，C 保存刷新配置，P 证明准确快照、B/L/M 和来源水位。历史 P 始终用自己的引用解释。生产读写使用公开定义及 B。7B5 之前创建的 MV 在部署前用旧版本或外部工具清理。带原根的残留表仍受通用表守卫保护。
3. 创建先确认 S 及必要 T，再发布 V。OR REPLACE 在原 S UUID 上以同一提交重置主分支数据、物理布局和文档根，确认后才写 V。外部替换 V、迟到的 V 版本与 S 的兼容性由下一次 REFRESH 按当前对象重新核对。无法适配时保留两边真实状态，并报告具体属性和原因。S 当前 P 的摘要、对象、快照和来源事实全部满足要求后，点名查询和改写才可服务该发布。点名查询也能按当前 V 展开定义，所有路径继续使用原授权。
4. 聚合刷新先用准确的私有 T 发布，再用 T 的确切快照发布 S。重置后的首次接续需要新 B 的代际、布局和来源端点证明。旧代 T 以同一 UUID 完成新代首次状态与必要布局更新。源端点改变时重新计算。缺失或身份冲突的 T 沿显式重建处理。
5. FE 的公开名与 V UUID 义务跟随原修改直到实际退出。未知结果继续保留原业务结论与外部效果证据。S 和 T 保留 provider OCC。StateStore 是可重建加速索引，冷启动按公开名观察 V 和 S，清单按请求所需事实逐页加载。
6. 公开 DROP 确认 V 删除及按名复查后，使用精确 UUID 和原领域证明向 REST 请求整表 purge。已退役的 T 以准确所属 S 和原所有权槽为证明。显式删孤儿在同一 catalog 完整核对公开引用及本地活动义务。对象缺失、请求回执和文件实际消失分别取证。普通表 DROP 使用其既有操作和清理规则，活表内部的快照与文件继续由表维护操作处理。

## 影响

一次语句可能先取得 S 的确定提交，再遇到 V 的未知结果。用户可以看到两个对象实际组合的状态。跨部署改名和更新遵从 REST 的可观察结果。本地原义务、精确读取和跨部署真实 REST 验证分别判断。
