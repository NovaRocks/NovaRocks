---
id: ADR-0346
title: "Retire pre-release inputs at their owning boundaries"
domain: [architecture-vocabulary, provider-spi, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0409
    scope: "Only the outer stale classification for stored definition analysis errors on REFRESH."
    link: "ADR-0409-evaluate-materialized-view-freshness-and-aggregate-recovery-against-source-bindings.md"
  - id: ADR-0358
    scope: "Replace the four-domain document and v1 nominal binding slots. Keep retirement and direct read rules."
    link: "ADR-0358-separate-iceberg-column-declarations-from-distinct-state.md"
  - id: ADR-0351
    scope: "Iceberg base table column listings validate the whole definition and isolate individual load or column failures. Direct reads and retirement rules remain."
    link: "ADR-0351-isolate-iceberg-base-table-failures-in-column-listings.md"
partially-supersedes:
  - id: ADR-0297
    scope: "Remove migration diagnostics for retired NovaRocks keys. Preserve current names and external configuration contracts."
    link: "ADR-0297-name-engine-concepts-by-responsibility.md"
  - id: ADR-0182
    scope: "Remove LARGEINT from the private Iceberg declaration. Keep recursive field IDs, history checks and the other four domains."
    link: "ADR-0182-iceberg-recursive-nominal-field-identities.md"
  - id: ADR-0252
    scope: "Replace only rule 5's recognition of retired numeric identities on Iceberg reads. Preserve conversions, error scopes and standard Fixed projection."
    link: "ADR-0252-trino-casts-and-row-error-scopes.md"
date: 2026-12-17
provenance:
  - "discussion: 2026-12-17, pre-release compatibility and whole-table validation of private Iceberg declarations"
code-anchors:
  - "novarocks-server/library/src/deployment_config/role_directory.rs (RoleDirectory::finish)"
  - "novarocks/connector/iceberg/src/schema_mapping/nominal_declaration.rs (decode_checked)"
  - "novarocks/connector/iceberg/src/table_definition.rs (discover_columns)"
  - "novarocks/connector/iceberg/src/storage_inspector/binding.rs (read_declarations)"
---

## 问题

在首次正式发布前，如何删除没有现行消费者的私有输入，同时保证当前配置、存量表和执行请求仍有明确的解释？

## 背景与执行事实

| 输入 | 解释者与有效范围 | 失败的影响 |
|---|---|---|
| 角色目录 | `RoleDirectory::finish` 检查剩余的 NovaRocks 属性。外部 Trino 属性另有版本和支持分类 | 未声明的角色属性按 `UnknownKey` 报告来源，阻止启动 |
| SQL 与存储定义 | `CREATE CATALOG` 由 USING 指定连接器。存储定义按公开视图名、保存的 SQL 和原解析环境分析 | 语法、能力和属性错误由相应消费者给出。刷新保留外层 stale 分类和原始原因，无效改写候选可单独跳过 |
| Iceberg 表 | `decode_checked` 解码完整的 `novarocks.nominal-types.v1`。HLL、Bitmap、tinyint 和 smallint 沿稳定字段 ID 检查历史物理类型 | 未知领域使声明损坏，读取任一列均失败。没有私有声明的标准 Fixed 沿正常 VARBINARY 投影 |
| 列发现 | `discover_columns` 仅在需要类型时读取声明。表名约束和所需列由原系统表请求提供 | 只请求列名时可继续列举。包含坏表且需要类型时，`information_schema.columns` 和 `system.jdbc.columns` 将错误交回本次请求 |

## 考虑过的选项

- **保留旧名表和逐列标记（成本否决）**。这能给出定向迁移建议，也能让旧表的部分列继续可读。代价是配置、计划事实、列作用域、普通与增量扫描都要长期理解废弃语义。首次发布前没有对应的跨版本承诺。
- **忽略未知声明或按宽度推断（设计否决）**。物理宽度无法证明逻辑身份。这样做可能把带领域的值静默当作普通字节读写。
- **发现时按表隔离错误（待评估）**。Trino 484 的 IcebergMetadata 在列举时可记录错误并跳过单表。采用这种策略会让客户端得到不完整的列清单，还要为不同来源的错误统一定义可跳过范围。本次保持当前投影和错误传播。
- **在所属入口使用现行契约（采用）**。保留准确的输入位置和原因，按本次请求真正需要的事实验证。删除废弃领域的识别后，未知值自然进入文档损坏路径。

## 裁决

1. **按消费者退役。** 同时撤下专属声明、生产者、消费者、测试控制与仅重放旧输入的样本。混合用例按有效断言拆开。外部协议、当前授权、协议预留和实际消费的兼容格式继续遵守各自契约。
2. **在投影前验证完整声明。** Iceberg 表读取须先解码声明再按 ID 选择列。空结果、未选字段与谓词剪枝均不能绕过损坏。列发现沿原投影取事实，精确限定正常表时不扩展到同库其他表。
3. **保持合法绑定稳定。** `read_declarations` 的 v1 编码保持字段顺序，普通、HLL、Bitmap 的名义域编号依次为 0、1、2，3 留空。整数域之后原有布尔位对所有合法定义仍写入 false。初始默认影响读取，仅写默认不影响读取。
4. **按当前错误处理。** 对无效定义保留公开视图、原 SQL、可得位置和内层原因。控制、资源和临时源错误继续按原分类传播。测试控制的失效授权仍须在首次投放前拒绝。

## 接受的妥协（诚实记录）

保留旧键的部署失去逐键迁移提示。含私有 LARGEINT 声明的表失去局部读取能力，即使只读其他列也需要先在外部迁移。批量取类型可能被一张坏表中断。引擎不改写用户数据或声明。有效表的绑定编码仍占用一个固定布尔位，以免正常 MV 被无故判为源变化。

## 何时重新评估

- 首次正式发布建立了明确的升级、降级或混部承诺，或有必须在线迁移的存量表时，按实际消费者、格式和支持窗口重新评估迁移入口。
- 客户端因单表损坏无法浏览其他表时，独立评估逐表隔离，明确清单完整性、可见诊断和不可跳过的控制错误。
- 读取事实格式需要升级时，在有跨版本对照与重新绑定策略后再评估固定编码位。
