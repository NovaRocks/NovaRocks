---
id: ADR-0298
title: "Bind Trino session properties to role and query owners"
domain: [sql-language, memory-governance, configuration]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0222
    scope: "Decision 9, legacy property names, hint priority and bounded recursive truncation"
    link: "ADR-0222-session-property-declarations-and-required-constant-evaluation.md"
  - id: ADR-0282
    scope: "Decision 1, per-attempt ceiling, original session limit encoding and node-wide pre-admission"
    link: "ADR-0282-be-query-memory-is-decided-by-the-original-work.md"
date: 2026-12-04
symptoms:
  - "连接已设置查询时限，为什么某条语句表现不同"
  - "query_max_memory_per_node / EXCEEDED_LOCAL_MEMORY_LIMIT / query.execution.recursion_depth_exceeded"
provenance:
  - "discussion: 2026-12-01, Trino session properties, deployment defaults and recursive convergence"
code-anchors:
  - "novarocks/query/statements/src/sql/session/registry/declarations.rs (system_declarations)"
  - "novarocks/server/frontend/src/query/session_property_computation.rs (QuerySessionPreparation)"
  - "novarocks/resource/memory/src/node_query.rs (NodeQueryMemoryLimit, NodeQueryLedger)"
  - "novarocks/sql/planner/src/analyzer/recursive_cte.rs (analyze_recursive_cte)"
  - "novarocks/execution/kernel/src/exec/operators/assert_num_rows_processor.rs (RecursionDepthExceeded)"
  - "novarocks/connector/iceberg/src/typed_read/runtime.rs (parquet_use_column_index)"
---

## 问题

一个 Trino 会话属性如何从 SQL 或 HTTP 生效，并在部署缺省、语句执行和各节点的资源裁决中保留准确含义？

## 背景与执行事实

| 边界 | 作者和事实 |
| --- | --- |
| 属性声明 | Query Application 按 Trino 484 的系统和 Iceberg 安装范围登记名称、类型、值域、可见性和支持状态。系统清单区分基础与条件安装。NovaRocks 独有属性采用 `novarocks_` 前缀。 |
| 部署缺省 | Server 预检 FE/BE 角色配置。Provider 按 catalog 实例和代次准备声明与可公开缺省。同一部署键可以在不同 BE 上取不同值。 |
| 会话与原语句 | FE 保留原文本、显式类型值、缺省和生效值。Trino Adapter 解析 HTTP framing，并投影成功效果及类型化错误。 |
| 分布式运行 | FE 冻结语句时钟和显式内存请求。各 BE 按本机的逻辑 QueryId 裁决内存。物理计划包修订 60 携带递归探测，Native 会话请求用 presence 表达字节额度。 |

## 考虑过的选项

- **部署、SQL 和连接各保一份属性默认表。设计否决。** 独立表便于单层变更，角色配置变化、catalog 重建和会话重放时会分裂值域与实际生效位置。
- **由 FE 广播统一额度或继续按尝试控制内存。设计否决。** 单值便于展示，本机实际管理员配置和跨尝试保留的对象都会改变节点裁决。
- **沿用有限递归截断。设计否决。** 省去额外一轮，却会将仍可展开的关系当成成功终态。探测轮给完整读取和写入发布提供收敛证据。

## 裁决

1. **一份声明，一次提交。** HTTP header、SET、RESET、SHOW 和 `WITH SESSION` 使用同一声明。SQL 必求值和原会话一次提交沿 [ADR-0222](ADR-0222-session-property-declarations-and-required-constant-evaluation.md)。语句覆盖只进入原语句快照，新输入按当前 catalog 代次核验。组内校验失败时丢弃整组，SET/CLEAR 随成功终页发出。SHOW 保留五列，隐藏项和私有来源分别按披露资格处理。合法但未支持为 Trino 13，未知名或非法值为 14，catalog 缺失为 44，HTTP framing 畸形为 400。
2. **有效会话完成后起算。** `query_max_run_time` 取 FE 部署键 `query.max-run-time` 的缺省 `100d`，允许 `0s`。在有效会话确认后、排队前冻结单调期限。排队、各次尝试和远端工作共用该预算。客户端联系期限、取消、终页和真实退出分别取证。
3. **同一 BE 按逻辑 QueryId 共享额度。** `query_max_memory_per_node` 接受绝对 DataSize。会话缺席时使用本机 `query.max-memory-per-node`，显式请求取两者较小值，`0B` 表示零额度。管理员缺省为本机配置治理容量的四分之一向下取整。各 Work 持有原出资、预留、实际分配来源、首因和最后释放。各次尝试和仍存活的 backing 参与同一节点账本。在受保护的正增长获准前裁决。节点查询限额首因映射为 `EXCEEDED_LOCAL_MEMORY_LIMIT`（131079）。
4. **递归深度界有独立收敛证据。** `max_recursion_depth` 绑定 FE 的 `max-recursion-depth`，缺省 10。完整消费最多保留锚点和 D 轮，另检查第 D+1 轮。全部参与方自然结束且无行才算收敛。探测遇行返回类型化错误，Trino 映射为 13。即使 DISTINCT 曾见过该行也报越界。提前结束沿实际需求撤回，写入在计算成功后才能发布。
5. **Iceberg 设置由消费角色冻结。** `parquet_use_column_index` 缺席时由各 BE 的实际 catalog 实例取本机 `parquet.use-column-index`。显式覆盖随 scan 冻结。读块几何、writer 分区上限和维护保留时长由 FE 目标实例准入。 `incremental_refresh_enabled` 取实例配置，只为新刷新选择策略，已有 Pending 沿原条件恢复。

## 接受的妥协（诚实记录）

- 移除旧属性名和旧 hint 优先级需要客户端与测试配置迁移。
- 第 D+1 轮增加完整消费所需的规划与执行工作。多分支递归继续使用原规划资源控制。
- 节点共享额度需要协调各 Work 的真实承诺与回收。FE 能展示的缺省受实际配置与披露资格限制。注册清单可识别的纯调优项和已知未支持项各自保留领域处置。

## 何时重新评估

- Trino 修改装配或属性类型时，用新版本实测注册范围核对本地声明、值域和错误投影。
- 扩展执行模式时，先核实正增长裁决点、尝试重叠和真实退款，再扩展节点内存保护的支持范围。
- 多分支递归规划触及现有资源上限时，按同一收敛合同重评轮次表示和需求交接。
- catalog 增加配置布局或刷新恢复方式时，核对缺省披露、私有状态与实例代次绑定。
