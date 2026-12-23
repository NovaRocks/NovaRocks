---
id: ADR-0370
title: "Keep SQL completion independent of estimated batch bytes"
domain: [sql-compiler, frontend-mv]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0338
    scope: "Rule 4 only, exclusion by remaining answer space. Name admission, verification and logical identity still apply."
    link: "ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md"
date: 2026-12-23
provenance:
  - "discussion: 2026-12-22, SQL completion limits and materialized view selection"
code-anchors:
  - "novarocks/sql/planner/src/compiler/completion.rs (CompletionLimits, reserve_need_batch, validate_facts)"
  - "novarocks/sql/planner/src/compiler/completion_catalog.rs (CatalogCompletionState)"
  - "novarocks/server/coordinator/src/mv/domain/rewrite_prep.rs (visible_names, accept_mv_rewrite_candidate)"
---

## 问题

SQL 规划器向 FE 请求目录、统计、扫描和物化视图事实时，哪些条件决定一批请求和答复能否用于继续编译？

## 背景与执行事实

规划补全在 FE 进程内进行。SQL 保留请求和继续编译的状态，FE 交回对应的事实。以扫描为例，逐项谓词保留原编号和执行资格，合并条件用于协商，答复带回原请求绑定。单点区间的上下界相等，这些位置还可能共享同一份长值。逐字段累加会反复计入同一值，无法据此确定实际内存占用或发送给 Worker 的报文长度。

| 阶段 | 判断依据 |
|---|---|
| SQL 发布请求 | 固定阶段轮次、实际发现的目录依赖、批内项数、不同请求总数及编号唯一性 |
| FE 准备改写候选 | 当前准入的目录实例、公开名顺序、本句看到的湖上事实、访问权限和适用性 |
| SQL 接收答复 | 批次种类、完整性、原始绑定、类型和保证资格。物化视图还要核验身份唯一性和基表范围 |
| 计划交付与执行 | 扫描协商、物理包编码、RPC 和 Worker 分别执行各自的容量与资源检查 |

## 考虑过的选项

- **设计否决**。以结构估算的固定上限拒绝整批，或用同一余额筛掉候选，执行简单，但共享方式和内部结构会改变合法查询能否编译。没有外部协议或实测能支撑用这一数值决定查询资格。
- **成本否决**。逐一追踪共享分配并精确去重可以改善占用估算，但需要跨表达式、目录、统计和视图定义跟踪所有权，仍无法预知最终报文大小。
- **采用**。按请求身份和语义推进补全，保留完整可表示的条件。Trino 484 的 Iceberg 对照中，完整单点集合可以参与裁剪，SQL 同时保留精确过滤。

## 裁决

1. **按协议推进补全。** 正常编译、仅取表结构和借用目录答复都不按结构字节数拒绝。新依赖可以触发发现轮次，不能借此绕过请求总数限制。只接受一轮的入口仍拒绝未解析完的视图依赖。
2. **保留完整扫描请求。** 在原列域表示限制内交付逐项条件和合并条件。答复必须匹配原请求。仅用于裁剪的项继续逐行过滤，元数据 DELETE 仍要求完整精确覆盖。实际资源、取消、超时和编解码错误沿原路径传播。
3. **按合格身份交付候选。** 部分替代 [ADR-0338](ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md) 第 4 条，取消按剩余答复空间排除候选。沿用该条参考 StarRocks 的 16 个公开名限制，核验失败和别名仍占名额，不补位。首次核验合格并交付后才记录目录名与视图 UUID，先前不合格的别名不妨碍后续合格项交付。

## 接受的妥协（诚实记录）

大集合和大型视图定义可同时驻留在 FE，峰值内存可能上升。更多合格候选参与改写也会增加规划开销。以此保留裁剪机会，并避免由内部表示决定候选资格。完成补全仍可能在后续真实容量检查中失败。

## 何时重新评估

若并发规划反复触发 FE 内存不足，先按批次种类测量峰值、共享比例和存活时间。若能以低成本获得可靠的实际占用，再评估按语句管理规划内存。若补全移到进程边界，按实际编码和传输协议重新定义准入。
