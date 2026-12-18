---
id: ADR-0350
title: "Isolate Iceberg base table failures in column listings"
domain: [provider-spi, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0346
    scope: "Replace projection-dependent checks and request-wide failure for Iceberg base table column listings. Keep retirement, binding and direct read rules."
    link: "ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md"
date: 2026-12-18
provenance:
  - "discussion: 2026-12-17, visibility and direct diagnostics for Iceberg column discovery"
  - "reference: Trino 484, IcebergMetadata and BaseIcebergConnectorTest"
code-anchors:
  - "novarocks/connector/api/src/connector/metadata_discovery.rs (DiscoveryTableColumnsUnavailable)"
  - "novarocks/connector/iceberg/src/metadata.rs (discover_table_async)"
  - "novarocks/connector/iceberg/src/table_definition.rs (discover_columns)"
  - "novarocks/server/coordinator/src/system_tables/metadata_provider.rs (emit_observed)"
  - "novarocks/server/coordinator/src/query_execution/completion_facts/system_source/show.rs (show_provider_error)"
---

## 问题

目录中有些 Iceberg 基表无法加载或展示列定义时，哪些列仍能列出，哪些失败必须交给原语句？

## 背景与执行事实

`information_schema.columns` 和 `system.jdbc.columns` 从同一次表观察取得列名、顺序和类型。SQL 可裁掉类型和默认值，甚至仅保留行数。若可见性取决于所选属性，客户端先统计列数再取详情，就可能在同一目录版本看到不同的表集合。

| 入口 | 判断依据 |
|---|---|
| 表名列举 | 目录名录。名字存在不保证表能加载 |
| 基表列清单 | Iceberg 在同一份表元数据上检查声明、列类型和写入默认值。FE 在输出本表首行之前决定是否省略整表 |
| SHOW COLUMNS 与表级 DESCRIBE | 改写前观察指定对象，保留直接诊断 |
| 业务读表 | 按读取所需的真实绑定与转换判断，数据可读性与列定义展示能力可以不同 |

## 考虑过的选项

- **按所选属性校验（设计否决）。** 名称投影开销小，但投影裁剪会改变结果行数，类型清单也无法稳定反映同一组列。
- **任一坏表终止整个清单（设计否决）。** 成功意味着每张候选表都能解释，但单个外部对象就会阻断客户端浏览其他表。
- **按错误类别统一省略（设计否决）。** 实现简单，但声明格式超限与实际资源申请失败可以是同一类别，远端请求和凭据准备也会报告相同的类别。
- **按单表操作隔离（采用）。** 与 Trino 484 的列举和直接访问行为一致。NovaRocks 由 Provider 标明具体操作，使 FE 能保留原语句控制、凭据和资源错误。

## 裁决

1. **按来源分类。** 只有在请求基表列时，目标表加载失败可标记为 `Load`，列定义解释失败可标记为 `Columns`。前者包括已发向目标表的 GET 被拒、目标连接失败和元数据解码失败。后者包括声明文档自身的字节与条目超限。确认缺失继续走原查找流程。授权准备、凭据解析与交付、目录枚举、原期限、取消、内存申请、记账和内部契约失败均向上传播。
2. **先验证，再投影。** `columns: None` 无需观察列。请求列时，即使只做计数，也要完成相同的可表示性检查。历史声明逐版本核对一次。按需构造返回属性，未选的默认值表达式不展开或复制。
3. **按入口消费。** 只有两份列清单可依据直接原因省略整张基表。精确点名和枚举使用同一规则，继续前复核原语句仍有效。FE 记录查询 ID、转义后的对象名和阶段。直接查看定义时还原原错误。保留原错误分类与公开细节，不按异常文字判断。
4. **保持原快照范围。** 沿用 [ADR-0226](ADR-0226-engine-metadata-through-typed-system-relations.md) 的类型化批、原序号、权限、视图、只读目标和写入源规则。一次省略不写回目录，不记缺表缓存，不追加重试。

## 接受的妥协（诚实记录）

清单可以成功但不完整，甚至整份为空。INSERT 与 CTAS 会持久化本次实际返回的行。客户端没有额外警告，需要借助 FE 日志与直接访问排查。只取名称也要付出完整解释的 CPU 成本。合法表在写入默认值无法展示时，也会从列清单消失并使直接查看定义失败。

## 何时重新评估

若清单成为要求完整性的审计输入，应先明确客户端如何辨认缺项及对应的目录版本。若宽表和长历史的实测成本影响交互查询，再评估按原表版本复用解释结果的收益、资源归属与失效条件。若上游把凭据准备与表加载拆成新的操作，应在来源处重新核对分类。
