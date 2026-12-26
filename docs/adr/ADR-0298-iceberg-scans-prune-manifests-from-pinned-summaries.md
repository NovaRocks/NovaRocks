---
id: ADR-0298
title: "Iceberg scans prune manifests from pinned summaries"
domain: [connector, iceberg]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0400
    scope: "The resource ruling that one manifest body is charged and released before the next one is opened."
    link: "ADR-0400-read-iceberg-manifests-in-parallel-per-catalog-generation.md"
  - id: ADR-0406
    scope: "The premise that an ordinary table scan reads every kept manifest before its first split exists, and that only static predicates may skip a manifest."
    link: "ADR-0406-discover-iceberg-files-while-splits-are-consumed.md"
date: 2026-12-02
provenance:
  - "discussion: 2026-12-02 static manifest pruning and historical writer semantics"
code-anchors:
  - "novarocks/server/frontend/src/query_execution/provider_read_facts.rs (prepare_read_opening)"
  - "novarocks/connector/iceberg/src/read_snapshot.rs (scan_candidates)"
  - "novarocks/connector/iceberg/src/manifest/scan_pruning.rs (PartitionProjections)"
---

## 问题

Iceberg 扫描何时能依据 manifest list 跳过数据来源，同时维持历史查询、删除可见性和文件覆盖证明？

## 背景与执行事实

| 事实 | 作者与用途 |
|---|---|
| 原读取用途 | FE 在普通基表 SELECT 或执行 SELECT 的 EXPLAIN ANALYZE 中验证精确绑定。用途随原 FE 句柄进入当轮 split 打开。 |
| 已提交来源 | 固定快照的完整 manifest list 按路径核对 descriptor。保留的对象由 `ManifestSource` 解释实际顺序、sequence 和行 ID。 |
| 分区必要条件 | Iceberg Provider 按历史 spec 的字段序位评价冻结静态列域。一个结果只有覆盖所有可能的写入类型和编码，才可用于排除。 |
| 删除与枚举完成 | 原删除观察核对全部 live delete 条目，并为保留数据文件计算适用删除。自然末批携带本次实际枚举范围。 |

## 考虑过的选项

- **始终开启全部 data manifest（成本否决）。** 统一读取全部文件事实，选择性高的查询也承担无关对象请求。依赖逐文件身份的调用者继续使用完整观察。
- **用当前 spec 或单一写入类型解释摘要（设计否决）。** 一次查询可以读到多个 spec，同一 spec 也可能横跨合法类型提升，截断和桶的物理结果依赖写入类型。
- **同时限制 delete manifest 和物化窗口（待评估）。** 可减少更多 I/O 和内存。删除侧首先需要证明跨来源冲突仍能检查，按需交付也需要独立的实际退出协议。

## 裁决

- **由原用途限定选择。** 普通基表的准确当前或历史绑定可选。要求全文件覆盖、指定文件、维护和 prepared source 的入口各自保留原读取范围。
- **只用必要条件排除。** 在登记并核对完整 descriptor 后，逐份评价 data 摘要。变换回绕和历史类型按照原值语义处理。可选摘要无法下结论时开启原对象。Scala、Java 或 Rust 写入所用的实际分区值都必须在必要条件内。
- **保留条目和删除作者。** 已打开对象依原序位绑定。选择候选不改变原删除观察的冲突规则或 BE 的逐行谓词。
- **自然结束保留实际覆盖。** 跳过任一 data 来源即标明逐文件清单未完整枚举。即使候选为空，聚合 MV 仍须从原作用域闸门领取并确认自己的空范围证明。
- **资源随原存储保留。** 普通扫描在读取正文前取得编码字节回执。同步解码返回后释放编码缓冲，并在开启下一份正文或移交结果前，从原 Source 的已配置 Internal Root 字节预算取得实际保留回执。额度不足立即返回类型化资源失败。独立存储共同消耗原预算，已准备列表的共享引用沿用其原回执。遍历与投影在原打开中让出执行权，恢复时检查原请求状态。

## 接受的妥协（诚实记录）

完整 list 仍由 SDK 一次物化，有候选的 manifest 也仍完整解码。SDK 步骤内部的 Avro 块、解压输出和中间值由 FE 进程余量覆盖。保留结果一经返回即同步尝试入账。准入失败时在原请求内销毁该结果。全量删除观察也会开启只引用被排除数据的删除对象，以保留跨来源冲突检查。整句规划统计可单独打开相同对象，split 阶段的少读要用该阶段的实际访问事件取证。

## 何时重新评估

- SDK 暴露可计量的 list/manifest 解码边界后，用原分配请求验证临时缓冲和已保留对象同时占用时的准入。
- 出现需要更早交付候选的工作负载时，验证按需交付能保留 list 位置、删除闭包及取消后的真实退出。
- 有独立证据能同时证明删除不适用与跨来源冲突可被发现时，再评估缩小删除来源。
