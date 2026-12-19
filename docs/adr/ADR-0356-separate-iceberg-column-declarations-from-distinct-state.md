---
id: ADR-0356
title: "Separate Iceberg column declarations from distinct aggregate state"
domain: [provider-spi, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0182
    scope: "Retain stable IDs and history checks. Only top-level Int fields carry narrow integer declarations."
    link: "ADR-0182-iceberg-recursive-nominal-field-identities.md"
  - id: ADR-0346
    scope: "Replace the four-domain document and v1 nominal binding slots. Keep retirement and direct read rules."
    link: "ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md"
  - id: ADR-0249
    scope: "Update rule 3 consumer examples for distinct aggregation. Actual consumers still determine implementation lifetime."
    link: "ADR-0249-trino-public-functions-and-internal-aggregate-identities.md"
date: 2026-12-20
provenance:
  - "discussion: 2026-12-19, private binary domains, narrow integers and distinct state"
code-anchors:
  - "novarocks/connector/iceberg/src/schema_mapping/nominal_declaration.rs (from_metadata_checked)"
  - "novarocks/connector/iceberg/src/storage_inspector/binding.rs (read_declarations)"
  - "novarocks/scalar/types/src/value_type_identity.rs (write_value_type_identity_observed)"
  - "novarocks/sql/planner/src/optimizer/cascades_rules/mv_rewrite/aggregate_rollup.rs (plan_rollup)"
  - "novarocks/server/coordinator/src/mv/domain/staged_create/private_aggregate_create.rs (logical_type_identity)"
---

## 问题

哪些类型事实应当随 Iceberg 表持久保存，哪些只在去重聚合、交换和物化视图维护时有意义？

## 背景与执行事实

| 语义 | 权威输入 | 消费者 |
|---|---|---|
| 窄整数列 | Iceberg 顶层 Int 的稳定字段 ID 与表属性 `novarocks.nominal-types.v1` | 建表、列发现、读取、写入和源绑定 |
| 普通二进制列 | Iceberg Binary 或 Fixed 及其准确长度 | 数据读写和 SQL 类型映射 |
| 精确去重 | `COUNT(DISTINCT x)` 选中的隐藏重载 `multi_distinct_count` | 普通计算，现行单输入 MV 按 Recompute 维护 PreviousResult |
| 近似去重 | `approx_distinct` 选中的输入、原始误差、精度与哈希规则 | 分段聚合的交换状态、MV 的私有状态表 T 和结果表 S |

T 可以用 Binary 存放草图。仅凭列的物理表示无法识别哈希方式、精度或合并规则。优化器的 NDV 统计、删除向量和有效性位图也各有独立消费者。

## 考虑过的选项

- **保留私有 HLL、Bitmap 列和函数名作为桥梁，设计否决。** 这能让旧输入继续解析，但要求没有当前消费者的协议长期保留，并把列类型与算法实现绑在一起。
- **忽略未知声明，按物理类型读取，设计否决。** 可以读取更多表，却可能改变结果类型、默认值与 MV 源绑定，甚至在写回时丢失语义。
- **按实际消费边界分开维护，采用。** Connector 解释表，函数作者描述算法，MV 验证持久布局。每份独立元数据只解码一次，保留完整历史校验。

## 裁决

1. **声明按 ID 生效。** v1 只接受 `tinyint`、`smallint`。逐版校验存在的字段，历史缺席合法。改名沿用 ID，同名新 ID 不继承。按所选 schema 投影，窗口在各自的元数据上核对所读字段。无属性时按标准类型读取。保留前缀、未知域、重复键及物理类型冲突由通用声明检查报告，禁止自动改写表。
2. **失败由入口解释。** 按 ADR-0351，仅两份列清单可在目标表加载或列解释失败时省略整张表。直接访问保留原错误。请求前授权、凭据交付、资源、取消和期限失败继续中止语句。普通未知函数遵守 [ADR-0348](ADR-0348-analyze-ordinary-arguments-before-reporting-unknown-functions.md)，先保留普通实参的首错，无候选且无其他适用诊断时返回 `FUNCTION_NOT_FOUND`。
3. **编号按作用域固定。** protobuf 各自在原作用域保留被撤下的名称和编号，包括三个读取句柄字段 18、9、10。值身份 `novarocks-value-type-v1` 的名义标签 2、3 留空，0、1、4 至 8 保持原义。读取绑定 v1 的名义位写 0，1 至 3 留空，整数位仍为 0、1、2，后续布尔位为 false。按消费子树和路径写入初始默认值，含投影到叶子的祖先默认值。仅写默认值和未读兄弟不改变叶子绑定。内核专属原因号 83、195、197、248、249、250 不再分配，共享的 InvalidEncoding 继续使用。
4. **按真实消费者保留函数。** ADR-0249 第 3 条中旧 `ndv`、`approx_count_distinct` 已无调用责任。精确去重的状态投影和结果生成仍各自绑定 `count_distinct_state`、`count_distinct_state_visible`，语义声明不能证明存在可执行内核。近似去重直接消费原重载，不拼接状态函数名。仅在分组和绑定等价时直接投影结果，不能跨组累加去重计数。
5. **交换与维护分别校验。** BIGINT 近似聚合的交换格式为 `novarocks/approx_distinct/hll-xxhash64-parameterized-v2`，维护格式为 `novarocks/mv/approx-distinct-sketch-v1`。绑定签名、原始误差、`trino-xxhash64-type-recipe-v2`、精度和非空草图分量分别核验，相同精度不能代替相同误差。按 ADR-0290 和 ADR-0333 从实际 T 头接续，先核实 T 再发布 S。

## 接受的妥协（诚实记录）

带未知域的表即使只投影普通列也不能直接读取，列清单可能缺表。没有自动迁移或混合版本解码。合法绑定仍要写入空出的固定位置，并承担逐版检查成本，以免已有 MV 在切换程序后失去源身份。

## 何时重新评估

出现有互读格式和真实消费者的公开草图类型时，为它分配独立身份并定义互操作测试。若外部系统要求嵌套窄整数或跨版本读写，先明确字段演进、支持版本与迁移责任。若要跨组改写，需先能从原分组取得可合并状态并验证重叠输入。
