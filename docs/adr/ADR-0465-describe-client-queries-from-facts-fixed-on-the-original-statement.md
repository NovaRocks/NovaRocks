---
id: ADR-0465
title: "Describe client queries from facts fixed on the original statement"
domain: [distributed-query-lifecycle, client-protocol]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0312
    scope: "Only the clause in decision 1 that serves QueryInfo at the original infoUri. Keep the authenticated native detail, its index and its owner check."
    link: "ADR-0312-observe-query-details-from-the-original-statement.md"
related: [ADR-0312, ADR-0401, ADR-0416, ADR-0432, ADR-0452, ADR-0453]
date: 2026-12-30
provenance:
  - "discussion: 2026-12-29, query management for the Trino web UI"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/query/statements/src/query_control/client_lifecycle/facts.rs (ClientQueryFacts)"
  - "novarocks/query/statement-context/src/statement_usage.rs (StatementUsageReader)"
  - "novarocks/query/statements/src/session_control.rs (QueryControlService::describe_query)"
  - "novarocks/server/coordinator/src/server/web_ui/query.rs (routes)"
  - "novarocks/query/trino-http/src/settings.rs (QueryInfoPage)"
---

## 问题

网页要列出查询、展示一条查询读了什么、用了多少资源，还要知道何时停止刷新。这些事实由谁保存，哪些随查询结束而固定，迟到的统计又怎样处理？

## 背景与执行事实

| 事实 | 产生的时刻 | 保管者 |
|---|---|---|
| 用户、来源、会话属性、客户端地址 | 提交与准入 | 原语句的登记 |
| 读取的表和调用的函数 | 分析并通过全部检查之后 | 原语句的登记 |
| CPU、行数、字节 | 各 Task 的状态和停止回执 | 原语句的用量，见 [ADR-0416](ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md) |
| 逐阶段的执行图 | 执行期间 | 可整份放弃的详情，见 [ADR-0312](ADR-0312-observe-query-details-from-the-original-statement.md) |
| 停止收集统计的时刻 | 收齐，或原执行结束观察 | 原执行，见 [ADR-0401](ADR-0401-collect-final-statistics-in-one-job-per-execution.md) |

例如一条查询已把全部行交给用户，但一个 Task 的停止回执还在路上。许可已经归还，后继查询已经运行，这条查询的 CPU 却还会增加。

## 考虑过的选项

- **从执行图生成网页详情，设计否决。** 图可以因内存不足而放弃，失败的查询常常没有图。网页遇到缺项会报错。
- **网页自定等待期限，设计否决。** 第二个期限会在准确回执到来之前固定数字，也会让同一条查询在两处有不同的结束时刻。
- **从授权记录反推引用，设计否决。** 授权记录含写入目标和策略对原表的自查，又缺少提前检查过的 `table_changes`。
- **事后查目录得到引用，设计否决。** 表可能已改名，视图可能已换所有者，得到的不是语句当时读到的对象。
- **为页面链接增加配置，成本否决。** 原生地址只差一段固定路径，调用者可以直接构造。
- **在原语句上保存轻量事实，由原执行决定何时固定，采纳。** 与 Trino 484 的 `QueryStateMachine` 职责相同。

## 裁决

1. **会话与引用归原语句。** 提交时的内容登记时冻结，准入后才知道的内容补一次。引用在同一次分析中另记，全部检查通过后公开一次，此后不变。失败或被拒的分析不公开引用。内部查询不增加条目。快照不含密码、令牌、Cookie 和额外凭据。
2. **统计在原 Task 报告上增加。** 所有计数沿 `TaskExecutionCounters` 上报，不经过执行图。数据量按批计逻辑字节，不跨批跟踪缓冲区。查询输入只计含扫描的阶段，输出只计把行交给客户端的根阶段。首页和配额的口径不变。
3. **定稿等三个条件。** 语句已结算，不再有 Task 可能贡献计数，失败正文不再需要等待。前两个条件首次同时成立时，在用量锁内固定界面计数。之后的迟到用量照常进入原语句和配额，不改动已固定的值。
4. **期限只有一份。** 收齐或原执行结束观察时，待收项清零。网页不等更久，也不延长清理。SQL 终页的条件不变。
5. **两种详情共用身份、权限和寿命。** 网页详情和原生详情读取同一条登记。每次请求重新判断权限。网页缺项填零或省略，原生详情区分未知和零。
6. **启用界面时 `infoUri` 指向页面。** 地址在登记时确定，全部分页相同。JSON 始终在 `/v1/query/{id}`，不随界面开关变化。这一条取代 ADR-0312 裁决 1 中在原 `infoUri` 上提供 QueryInfo 的部分。

## 接受的妥协（诚实记录）

网页上的 0 可能是没有收到，这是原版页面的限制。字典列的数据量按平均条目估算，数据偏斜时有误差。

历史中的每条查询多保留一个用量读者，直到记录移除。清理期限配得很长时，失败查询的页面会多轮询一段时间。

启用界面会改变 `infoUri` 的内容。直接读取它的脚本要改为构造原生地址。

所有查询都会经过新增的计量点，包括没有启用界面的部署。

## 何时重新评估

- 若字典估算让用户误判数据量，再比较精确计数的成本。
- 接入阶段信息时，把阶段是否已最终并入同一个定稿判断。
- 若历史中的用量读者成为可测的内存来源，定稿后改存固定数值。
