---
id: ADR-0338
title: "Verify MV rewrites against the lake without frontend storage"
domain: [frontend-mv, configuration, frontend-durable-records]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0370
    scope: "Rule 4 only, exclusion by remaining answer space. Name admission, verification and logical identity still apply."
    link: "ADR-0370-keep-sql-completion-independent-of-estimated-batch-bytes.md"
  - id: ADR-0343
    scope: "Retention of the storage contract and backend implementations in rule 5 only."
    link: "ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md"
  - id: ADR-0344
    scope: "Background discovery and the duration of cold misses after restart. Query verification, local writes and stateless deployment remain in force."
    link: "ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md"
partially-supersedes:
  - id: ADR-0294
    scope: "Rule 5, local MV projection and reconstruction. Public definition and private object ownership remain in force."
    link: "ADR-0294-iceberg-materialized-views-bind-public-definitions-to-private-storage.md"
  - id: ADR-0122
    scope: "FE production database opening and configuration. Provider isolation remains in force."
    link: "ADR-0122-sqlite-is-the-only-production-state-store.md"
  - id: ADR-0143
    scope: "FE scheduling and draining abandoned attempts. Provider attempt semantics remain in force."
    link: "ADR-0143-state-store-answers-only-issued-attempts.md"
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 lake-backed MV identity and query-scoped rewrite discovery"
code-anchors:
  - "novarocks/maintenance/mv/src/rewrite_index.rs (RewriteIndex)"
  - "novarocks/server/coordinator/src/mv/domain/rewrite_prep.rs (freeze_materialized_view_fact_with_ports_async)"
  - "novarocks/sql/planner/src/compiler/completion_driver.rs (rewrite_or_statistics_step)"
  - "novarocks-server/library/src/deployment_config/role_directory.rs (RoleDirectory)"
---

## 问题

FE 丢失全部本地状态后，怎样识别、读取和刷新 Iceberg 物化视图，并控制普通查询为透明改写付出的湖上读取成本？

## 背景与执行事实

公开视图 V 记录定义和私有结果表 S 的位置。S 的当前元数据、绑定文档 B 和适用发布 P 共同说明已发布的内容。聚合状态表 T 可以领先于 S，不能用 T 的新头替代 P 指定的端点。ADR-0305 继续规定发布与查询新鲜度的分工。

| 问题 | 依据 |
|---|---|
| 逻辑上是哪一个 MV | 准入的 catalog 名和 V 的 UUID。名字用来定位对象，改名可以保留 UUID。 |
| 本句可否使用结果 | 原语句观察的 V、S 对象、适用的 B 和 P、依赖端点、访问权限和读取策略。 |
| 哪些名字值得核验 | 当前 FE 的 `RewriteIndex`，按结构化来源表名反查，分区只对当前准入的 catalog 运行时实例可见。 |
| 谁能确认写入 | 原请求的回执或按原请求完成的核实。后继发布不能裁决前一请求。 |

## 考虑过的选项

- **设计否决**。持久化 FE 投影便于重启后直接查找，但其他 FE 可修改湖上对象。让本地投影决定身份或资格需要一套跨 FE 的一致性协议，违背各 FE 可独立启动和读取的约束。
- **成本否决**。每句先列出全部公开视图可以发现外部 DDL，代价随不相关视图数量增长。按来源反查把普通查询的工作限制在相关对象上。
- **采用**。参考 StarRocks 的外表反向边和默认候选数 16，截断后不补位。StarRocks 可先按已知状态与相关度筛选。这里仅保存身份，按公开名排序，截断后再回湖验证。按名字使在途安装失效，沿用 Trino 按键作废的思路。
- **待评估**。后台扫描可补充冷索引和外部 DDL 的遗漏，扫描频率、资源消耗及部分失败后的合并语义需独立裁决。

## 裁决

1. **按湖上身份核验**。点名读取、刷新、清理和管理直接读取本句需要的湖上事实。清理另查真实引用和在途 S、T 保护。改写索引为空或过期不能证明对象不存在。
2. **只写入已确认的变化**。CREATE 和 REPLACE 用最终确认的 V、S 和本次 B 重建边。公开 DROP 生效即清除对应对象，私有清理另行结算。RENAME 清除原名后重读目的对象，读失败只损失一次索引命中。每次写入都核对当前运行时实例。
3. **按名字修订号失效**。即使清除空项也推进名字修订号。重读期间有同名写入就丢弃安装。查询只有确证对象消失或身份改变时才可移除自己读到的那一项。同内容的新条目受保护。授权失败、未首刷和暂时不可读均保留条目。
4. **每句一次候选请求**。SQL 完成原查询分析后按需请求，FE 先排除未准入和旧实例，再跨 catalog 取前 16 个公开名。失效、别名、无权限和超出剩余答复空间的项都占名额。只在能交付时保留首次合格的逻辑身份。真正的语句失败仍走原错误路径。
5. **FE 无持久库宿主**。角色启动不推导数据库路径，不读取或修改旧库，不启动清扫器。两类角色在预览和启动时均将旧键报告为 `UnknownKey`。通用 StateStore 契约和各实现的证据释放责任保留。

本裁决部分替代 ADR-0294 第 5 条关于本地投影的规定、ADR-0122 关于 FE 打开 SQLite 的规定和 ADR-0143 关于 FE 驱动清扫的规定。公开定义与私有表归属、各存储实现的依赖边界以及原请求的三态结论继续有效。

## 接受的妥协（诚实记录）

重启后改写索引为空，点名读取与刷新也不会预热它。不同 FE 的索引可以不同，错序写穿可能暂时丢失有效候选。若前 16 个名字始终未首刷，第 17 个即使一直可用也不会参与改写。查询仍可按原基表执行。升级前需要移除旧配置，旧数据库由部署方自行保管。

## 何时重新评估

当冷启动或外部 DDL 后的漏选持续影响负载时，评估后台对账及完整列举的实际请求成本。若观测到有效候选长期排在窗口外，再以命中率、规划耗时与湖上读取次数比较排序和窗口大小。只有新的产品能力需要独立的持久状态时，才重新决定存储宿主、配置和恢复职责。
