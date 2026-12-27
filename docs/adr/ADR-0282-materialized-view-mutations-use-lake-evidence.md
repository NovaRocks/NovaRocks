---
id: ADR-0282
title: "Materialized view mutations use current lake evidence"
domain: [frontend-mv, table-maintenance]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0422
    scope: "Rule 2. Disabling incremental refresh requires complete recomputation. Keep conditional publication."
    link: "ADR-0422-choose-materialized-view-refreshes-from-current-inputs.md"
  - id: ADR-0333
    scope: "Pending-based recovery and exclusive coordination. Named lake observations, original request evidence and conditional commits remain in force."
    link: "ADR-0333-verify-materialized-view-refreshes-within-the-statement.md"
partially-supersedes:
  - id: ADR-0268
    scope: "Persistent management admission and cross-process writer recovery for Iceberg materialized views."
    link: "ADR-0268-iceberg-mv-converges-from-the-original-commit.md"
  - id: ADR-0278
    scope: "Ruling 7 startup grace, non-aggregate writer registration and aggregate takeover."
    link: "ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md"
date: 2026-11-29
provenance:
  - "discussion: 2026-11-29 accepted explicit MV operations, exact named binding and concurrent lake publication"
code-anchors:
  - "novarocks/frontend-application/src/mv/domain/lake_rebuild.rs (current_from_named_table)"
  - "novarocks/frontend-application/src/mv/domain/iceberg_refresh/async_preparation.rs (prepare_refresh_binding_candidate_with_replay)"
  - "novarocks/mv-application/src/persistence/keyed_documents.rs (resolve_current_keyed_documents, named_drop_identity)"
  - "novarocks/connector/iceberg/src/commit/mv_send.rs (require_full_refresh_marker_keys)"
  - "novarocks/frontend-application/src/query_execution/completion_facts/system_source.rs (LakeMaterializedViews)"
---

# ADR-0282 物化视图操作取证于湖上当前对象

## 问题

当多个 FE 能访问同一 Iceberg 物化视图时，每次操作凭什么选择对象、输入快照和提交条件？

## 背景与执行事实

| 事实 | 权威来源 | 消费者 |
|---|---|---|
| 对象身份 | 已授权 catalog 代次、名字、Iceberg UUID、同一 metadata 的绑定根 | 点名操作、状态查询 |
| 可读数据 | 当前适用 P、该 P 绑定的 S 快照和已验证的解释 | 直读、查询改写、下游刷新 |
| 已发布进度 | P 中每个源 occurrence 的准确对象和端点 | 普通刷新、严格恢复 |
| 删除核验义务 | 对象上的 Pending、Invalid 及关联的原 P 和窗口 | 原操作或另一执行者的严格恢复 |
| 未决语句效果 | 原派发方保留的操作证据和实际收束结果 | 本 FE 的结算和按 UUID 查询的计数 |

StateStore 加速已知对象的定位。冷启动从预置 catalog 建立 Provider 能力，点名语句读取所需对象和依赖。
本地投影的 Avro 第 8 版移除旧管理身份。新读取器仍校验并解码旧投影的准确身份，以清理对应索引。旧读取器不能消费新投影，同一代内继续做双向兼容校验。

新版对象若因聚合实现不可用而停留在 CREATE 后的空表，可按名 DROP。该出口要求新配置格式、无旧管理槽、Provider 的未发布证明及没有 Current 快照。旧聚合对象与已发布聚合数据仍沿原限制处理。
显式清单按查询约束枚举允许的范围。重启后同一湖上对象继续通过其绑定根识别。

## 考虑过的选项

- 常驻调度、持久写者与启动登记可以在部署内合并工作。**设计否决。** 独立访问同一 catalog 的执行者要共享对象上的提交依据，部署内登记无法约束其它执行者。
- 依赖 StateStore 补齐启动清单有利于早期查询改写命中。**设计否决。** 清单失败会影响原本可访问的点名对象，名称缓存也无法证明今天同名对象的 UUID。
- 为公开 DROP 增加远端 UUID 条件。**待评估。** 当前 REST DELETE 以名称寻址。Provider 预检能确认发出之前的对象，协议是否支持条件删除仍由 catalog 决定。

## 裁决

1. **只由显式操作刷新。** REFRESH 和 `ALTER MATERIALIZED VIEW … EXECUTE rebuild` 在原语句内处理点名目标。嵌套输入冻结上游已有的可服务发布。外部编排按依赖顺序提交。
2. **同端点完成须由领域证明。** 健康 P、原定义与解释、目标资格及有序源 occurrence 的身份和端点一致时签发 `NoChange`。Trino 返回 `rows BIGINT` 一行零计数。会话的全量策略偏好适用于需要计算的刷新。源端点推进而可见内容净零时发布新 P。
3. **沿原尝试结算。** 固定 main 的增量使用准确 UUID 和 main 条件。已通过原预检的独立执行者可以在同一原 P 上各写一笔 Pending。原执行者从同一湖上观察核验自身标记与位置删除布局，允许同一对象、P、main 和映射上新增的活动 Pending。Iceberg 为这条内容应用路径按实际数据基准比较预备与写会话，保留快照、schema、分区、配置和其余湖上事实。比较剔除已核验封装的 Pending 属性及元数据维护历史，位置读取仍固定到实际取得的元数据对象。派发前由 MV 核验准确标记与 Current。普通严格恢复遇到多笔活动义务时要求显式 rebuild。全量按实际父快照进行每轮原子覆盖，保存产生结果的原源端点。发布响应未知时沿原证据查询效果。任一执行者的本地取消或拒绝只能证明其自身状态，解除共享 Pending 需要湖上证据。
4. **读取固定已验证的版本。** 选中改写时扫描冻结的目标 UUID 和 P 所绑定的 S 快照。资格不足时执行原基表计划。状态表报告湖上资格，并单独投影当前 FE 在该准确对象下的未决效果。
5. **旧格式保守处置。** 遗留管理槽或旧调度配置格式使对象退出新管理路径。公开 DROP 需要独立验证对应绑定根、对象身份和非聚合解释。新建目标使用新的配置格式和新的 UUID。

## 接受的妥协

公开名的首次迟到 DROP 可能删除同名后继对象。进程内保留原操作身份及结算责任，外部发布与清理各自取证。
Cold Store 缺少可选改写索引时，首条查询可能直接读基表。聚合状态写入及显式维护过程依各自能力交付。

## 何时重新评估

- Catalog 公开条件 DELETE 或引入唯一命名的私有存储对象时，重新核对公开名与物理对象的删除边界。
- 聚合状态能在多个执行者间按原端点和结果证明提交时，扩展对象能力合同。
- 原生轮次验证与负载证据显示按需索引的收益不足时，重新评估授权范围内的可选索引补充入口。
