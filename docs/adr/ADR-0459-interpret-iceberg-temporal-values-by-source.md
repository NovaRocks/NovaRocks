---
id: ADR-0459
title: "Interpret Iceberg temporal values by source before using file statistics"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Trino 484 timestamp reads and Iceberg v3 DATE evolution"
code-anchors:
  - "novarocks/storage/fs/src/physical_reader/orc/scalar.rs (normalize)"
  - "novarocks/connector/iceberg/src/schema_mapping/date_promotion.rs (DatePromotion)"
  - "novarocks/connector/iceberg/src/manifest/scan_pruning.rs (bounds_describe_read_values)"
  - "novarocks/connector/iceberg/src/catalog_control/statistics/temporal_bounds.rs (TemporalTarget)"
---

## 问题

同一列可来自文件、分区或默认值。统计、裁剪和改列如何与实际读出的时间值一致？

## 背景与执行事实

ORC 文件的时间戳秒数和小数部分独立编码。Trino 484 对负秒且小数非零的值减一秒。
写入的无区时间戳 −999999 微秒和 +1 微秒可能都编码为秒 0、小数 1000 纳秒。
按读取结果筛选 +1 微秒时，写者记录的日期、桶或上下界可能排除前一行。

Iceberg V3 可以把 DATE 提升到无区时间戳，旧清单仍可把同一字段的边界记为天数。
若直接按当前列单位解释，统计范围和查询结果会落在不同日期。

## 考虑过的选项

- 仅依照当前列类型解读整数会丢失天数和时间戳的区别。
- 沿用写者生成的全部边界可以减少读取，但与 Trino 484 无过滤读值的逐行筛选可能不一致。
- 区分来源，在读者交付前完成值转换。统计仅使用覆盖这些值的界限，代价是部分文件必须保留到行过滤。

## 裁决

1. FS 负责 ORC 物理时间戳的秒与小数，使用宽值承载纳秒，补齐当前 SDK 尚未执行的负秒修正。Connector 按 Iceberg 注解解释单位和时区，精度损失或溢出时失败。identity 常量直接使用分区槽，包括显式 NULL。分区值和默认值不经过 ORC 秒数修正。
2. 读取、登记、改列和统计共用表版本及源类型决定的日期提升。V3 无区时间戳按当天零点受检换算。改列前同时转换初始默认值和写入默认值，核对分区变换。Java REST 目录会用原 DATE 变换校验当前分区，不能为提升后的列提交原年、月、日规则。当前规则依赖这些变换时在提交前拒绝。仅历史规则中的日历变换保留原值。缺少表版本的专用读取不能据此推断提升资格。
3. 清单和文件裁剪只使用适用于实际读值的边界。无法证明整文件匹配时不能以元数据删除代替逐行判断。SHOW STATS 和规划估算按文件来源分别汇总上下界，任一侧缺证只使该侧未知。可选统计转换失败不替代读取可达实值时的错误。

## 接受的妥协（诚实记录）

部分 ORC 时间谓词会读取更多文件。旧 DATE 清单仍按天数解读。若外部重写把清单字段标为时间戳却保留四字节日期界限，当前 SDK 无法按该声明解析，普通读和统计都报告不支持。其他损坏保留原错误。

## 何时重新评估

切换 ORC 解码器时，用同一批原始秒数和小数重验负秒，避免重复修正。Iceberg SDK 原生支持重写清单的跨类型边界后移除专用错误归因。若写者能证明统计覆盖读值，可在相应来源上恢复裁剪。
