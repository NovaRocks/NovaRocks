---
id: ADR-0288
title: "JSON relations use canonical keys and original representatives"
domain: [join-execution, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - "ADR-0356: decision 1, outer scalar guards on extracted membership probes only"
date: 2026-11-30
provenance:
  - "discussion: 2026-11-30 JSON value equality and distributed grouping"
code-anchors:
  - "novarocks/functions/src/json_canonical.rs (normalize_json_key_in)"
  - "novarocks/sql/src/optimizer/cascades_rules/implement.rs (ordinary_hash_condition)"
  - "novarocks/sql/src/optimizer/cascades_rules/json_grouping.rs (prepare_json_grouping)"
  - "novarocks/physical-plan/src/validation/aggregate.rs (representative aggregate state validation)"
---

## 问题

SQL 如何让相等 JSON 在表达式与分布式关系运算中得到一致的结果，同时保留真实输入的呈现？

## 背景与执行事实

JSON 原值拥有名义类型、数字标度、对象成员顺序和重复成员。规范键刻画比较等价类。数字 `1`、`1.00` 与 `1e0` 可共享一个键，每个原值仍可独立显示。SQL NULL 由 Arrow 有效位表示，JSON null 具有自己的有效值和规范键。规范化算法和原成员键见 [ADR-0273](ADR-0273-native-json-values-and-binary-membership-keys.md)。

| 消费位置 | 键与输出责任 |
| --- | --- |
| 表达式和数组关系 | Functions 提供受控叶键准备，Value Arrays 按原域递归和判定 NULL。 |
| 标量 IN 子查询 | 原布尔用点授予 probe 行需求，LeftMark 以现有 Binary 键消费完整右关系。 |
| 普通等值连接 | Join 作者签发每侧的 BinaryView 键列，原 Exchange 和局部索引按准确键位置工作，连接输出保留原类型。 |
| 分组及关系去重 | 聚合以隐藏键确定比较身份，单个完整的输入行元组承载原值输出。局部阶段沿原聚合状态交付这个元组。 |
| 精确聚合 | 每个调用按实际参与行计算键。COUNT 忽略 SQL NULL。ARRAY_AGG 保持真实候选值，窗口依帧序选出代表。 |

Trino 484 的类型等值及哈希使用同一语义关系，分组从实际存入的行读取代表。NovaRocks 的实例分区算法和 [内容身份](ADR-0223-result-content-identity-and-deterministic-fingerprints.md) 各有自己的冻结合同。

## 考虑过的选项

- **设计否决 · 以原始 JSON 字节作为共享关系键。** 最省转换步骤。对象重排和等价数值拼写能落到不同目的地，完整键核验也会把它们分成不同组。
- **设计否决 · 以规范化值作为组的公开结果。** 省去附加状态和导出逻辑。公开结果会丢失实际标度、成员顺序或完整原输入元组。
- **成本否决 · 把 JSON 原值验证、规范化和受控存储整体下移。** 低层可以自足计算 JSON 键。类型、错误和 Work 授权需要随之重划。显式叶端口沿现有依赖方向复用同一个作者，代价是准备接口需要准确线程化。

## 裁决

1. **原用点授权准备。** 动态键准备沿原表达式选行、递归可达性和调用的 Work。IN 在活动守卫中计算左 probe，把完整右侧的空集、命中和 SQL NULL 交给原三值归约。聚合在原实参求值后以每个调用的 FILTER 选择决定新增键工作的范围。
2. **连接先证明原匹配域，再签发隐藏键。** 普通等值的原配对求值、源序前缀、两侧来源及外连接位置一起决定是否允许提键。获准的完整 JSON 输入通过冻结的 BinaryView 投影进入分布推导。真实 Exchange 导入和两侧哈希用点共用该键位置，并以完整字节确认相等。适用残余谓词继续按原求值域执行。
3. **组身份与代表各有声明。** Repeat 补 NULL 后投影规范键和原值元组。聚合为每个实际组保管一个完整输入元组，并沿相同组身份合并局部状态。导出检查代表存在，按原字段类型和空性发布。观察表示的谓词在代表选出后求值。
4. **按实际存储结算。** 键、准备索引、临时空间和真实原值分别沿操作宿主取得资金，输出 backing 由实际持有者保管到末次释放。Binary 与 BinaryView 使用各自实际表示边界。

## 接受的妥协（诚实记录）

规范键和原值可能同时留存，局部分组还需传输代表状态。择取真实元组允许无序分布输入产生不同的实际代表。使用精确受检的同一组通道和实际 backing 计量，保有 SQL 正确性及正常释放边界。

## 何时重新评估

当受控键准备扩展到更多名义类型且可共用下层值、错误与 Work 接口时，重评作者边界。复合值获得冻结的分布与结果契约后，再扩展复合键放置及原生集合关系。实际观测到重复键准备或代表留存带来资源压力时，优先检查现有操作的缓存寿命和交付布局。
