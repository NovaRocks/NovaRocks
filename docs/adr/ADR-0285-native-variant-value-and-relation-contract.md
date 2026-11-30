---
id: ADR-0285
title: "Native Variant values, typed relations, and Trino presentation"
domain: [sql-language, functions, join-execution, physical-plan, root-result, iceberg]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0273
    scope: "Item 1 format version and retained numeric presentation facts."
    link: "ADR-0273-native-json-values-and-binary-membership-keys.md"
date: 2026-11-30
provenance:
  - "discussion: 2026-11-30 native Variant SQL operations and frozen key contracts"
code-anchors:
  - "novarocks/value-arrays/src/variant/mod.rs (VariantRef)"
  - "novarocks/functions/src/variant_value/relation.rs (KeyCursor)"
  - "novarocks/type-contract/src/partition.rs (PartitionHashAlgorithm)"
  - "novarocks/functions/src/variant_value/presentation.rs (write_json_primitive)"
---

## 问题

VARIANT 怎样在 Parquet 读入、SQL 表达式、分布式关系键和 Trino 结果之间同时保持原值与比较语义？

## 背景与执行事实

| 边界 | 生产与消费的事实 |
|---|---|
| Parquet 与 Native 值 | Lake provider 重建顶层 metadata/value。Value Arrays 按受检长度信封借用准确根，按字典及目录访问子值。对象字段按名称有序，物理偏移独立。 |
| 表达式 | 完整名义 VARIANT 选择下标、空值断言和显式转换。Functions 持有值政策，经原已选行域、TRY 作用域和 Work 观察处理。 |
| 关系与放置 | Variant 的语义键来自原可达值。组、连接、IN 各自解释 SQL NULL 与匹配资格。原输入载体继续保留展示与输出。 |
| Trino 客户端 | 协议根据协商能力投影二进制、内联 JSON 或 JSON 文本。顶层与容器叶均使用原声明。结果游标继续支付实际分段与背压。 |

## 考虑过的选项

- **按原字节比较，设计否决。** 等值数值可能有不同原语宽度，同名字段可能使用不同字典和物理顺序。把这些字节作为关系键会改变 join、DISTINCT 与分布一致性。
- **把逻辑下标放在合成 Scan 输出，设计否决。** SQL 的需求、类型转换与首错属于已选表达式。普通 Scan 的字段必须与 Provider 的实际输出相符。
- **由 Provider 直接裁剪 Variant 物理子列，待评估。** 有匹配的 shredded 布局时可节约 I/O。需要证明未存于该子列的值、缺失与嵌入 null，并覆盖源文件布局及原错误观察。

## 裁决

1. **受检原值。** 名义 VARIANT 使用 LargeBinary。信封保存小端 u32 payload 长度、Parquet metadata 与一个准确的根。对象子值以选中字段的起点和自身编码尺寸取值。数组使用受检相邻偏移。大小拒绝由实际字段、Arrow 表示和原 Work 裁决。
2. **表达式选行。** 普通下标复用原严格需求。对象缺字段得到 SQL NULL，数组以 1 为起点。嵌入 null 是原值。显式转换区分可捕获的行错误与格式、容量或停止事实。常量折叠与动态行共享生产者。
3. **值等值与独立 occurrence。** 精确数值、可表示为同一精确数值的二进制浮点、时间和容器按逻辑域归约。有符号零合并。含 NaN 的 Variant 不能匹配另一 occurrence，即使两者借用同一 backing。根 SQL NULL 沿原三值或 null-safe 规则。
4. **用途冻结。** 等值 join 使用带版本的 Variant 匹配声明。标量 IN 保持真实 RHS 非空与 SQL NULL 事实，复合 IN 沿逐对普通比较归约。相等可合并组键按相同语义 hash 放置。完整组键已证明不可合并时，原 Task 和 driver 的分组放置各自分配一次，局部 KeyId 保管该 occurrence。精确 DISTINCT 状态保留可匹配键集合与非 NULL 独立计数。
5. **原值与呈现。** JSON 原生格式在既有类型化数字之外保留 Variant 转换所需的经验证数字 token。比较与目标转换消费相应值语义，呈现保持参照 token。Variant 的 HTTP 二进制模式保留原 metadata/value，内联和文本模式共享有界呈现。带时区时间戳沿 ADR-0220 的 UTC 规则。
6. **兼容与所有权。** JSON 值格式、键用途、聚合状态、计划包和已安装目录进入同一个 Native 兼容岛。Iceberg 继续在写前明确拒绝 Variant 目标。Scan 保留真实字段与 Provider 输出保证。

## 接受的妥协（诚实记录）

普通文件读取先交付完整顶层值，宽对象仍承担整值 I/O。需要跨算子保留的子值按已签大小复制并保留原字典。语义键的解码和规范化使用原预算，可合并键才进入候选桶。显式的新键和新格式需要一次 Native 精确岛切换。

## 何时重新评估

当 Provider 能针对现有 shredded 及未 shredded 文件证明准确子列读取、错误需求和缺失值时，重新评估物理投影。当原 null-aware 放置能跨分区收齐真实 RHS 非空与 NULL 事实时，重新评估标量 IN 的分布边界。任何格式、匹配、目标写入或时间呈现扩展都需要新的冻结和对照证据。
