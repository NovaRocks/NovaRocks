<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 一条查询怎样到达 BE 并返回结果

[跟踪广播连接和动态过滤](join.md)

[架构索引](README.md) · [应用职责](application-domains.md) · [调试步骤](../development/debugging.md)

使用[本机集群](../../user-guide/deployment/README.md)和同一个客户端，分别执行下面三条独立语句。要调试分布式调用，请启动独立 FE 和 BE。

```sql
EXPLAIN SELECT x, 10 / NULLIF(x, 0) FROM (VALUES 2, 0) t(x) ORDER BY x;
SELECT x, 10 / NULLIF(x, 0) FROM (VALUES 2, 0) t(x) ORDER BY x;
SELECT x, 10 / x FROM (VALUES 2, 0) t(x) ORDER BY x;
```

第一条返回计划，第二条返回 (0,NULL) 和 (2,5)，第三条返回 `DIVISION_BY_ZERO`。三条语句各有独立的查询 ID。普通 EXPLAIN 能成功，仍需执行查询才能验证实际的行计算。

## 先找第一处行为差异

| 现象 | 代码入口 | 对照内容 |
|---|---|---|
| POST 失败或没有后续结果 | [路由](../../../../../novarocks/query/trino-http/src/routes.rs)、[请求头](../../../../../novarocks/query/trino-http/src/request.rs)、[分页登记](../../../../../novarocks/query/trino-http/src/registry.rs) | 身份、会话、查询 ID、客户端是否请求下一页。首次登记与开始执行分开观察 |
| 语法或语句不支持 | [Parser](../../../../../novarocks/sql/parser/src/)、[语句准入](../../../../../novarocks/query/statements/src/sql/trino_admission.rs) | 位置、AST、`admit_trino_statement` 的语句分类。PREPARE 和 EXECUTE 先查看[预编译处理](../../../../../novarocks/query/statements/src/sql/trino_admission/prepared.rs) |
| 列类型、NULL 或函数不符 | [表达式解析](../../../../../novarocks/sql/planner/src/analyzer/resolve_expr.rs)、[类型分析](../../../../../novarocks/sql/planner/src/analyzer/expression_typing.rs) | 名称、类型、转换、所选重载，以及哪些输入需要求值 |
| 计划变化 | [逻辑计划](../../../../../novarocks/sql/planner/src/planner/logical/)、[优化器](../../../../../novarocks/sql/planner/src/optimizer/)、[物理计划](../../../../../novarocks/sql/planner/src/planner/physical/)、[分布式规划](../../../../../novarocks/sql/planner/src/planner/distributed/) | 关系输出、表达式与排序键、数据分发、fragment 边界 |
| BE 拒绝 Task | [计划编码](../../../../../novarocks/query/statements/src/preparation/physical_encoding.rs)、[请求预检](../../../../../novarocks/rpc/codec/src/resource_preflight.rs)、[准备队列](../../../../../novarocks/coordination/worker/src/coordination/preparation.rs)、[Task 安装](../../../../../novarocks/execution/worker/src/worker_task_execution/execution_host.rs) | 版本、节点和 Catalog 资格、容量、计划包以及绑定的输入布局 |
| 计划正确但行值或错误位置有误 | [本地编译](../../../../../novarocks/execution/local-compiler/src/)、[流水线](../../../../../novarocks/execution/kernel/src/exec/pipeline/)、[表达式求值](../../../../../novarocks/scalar/expression/src/evaluator.rs) | 物理列、选择行、输入批次、NULL 和错误来源。比较两条 SELECT 在 x=0 上的求值 |
| 值正确但客户端展示有差异 | [列声明](../../../../../novarocks/query/trino-http/src/columns.rs)、[结果驱动](../../../../../novarocks/query/trino-http/src/driver.rs)、[错误映射](../../../../../novarocks/query/trino-http/src/error_mapping.rs) | 直接核对响应页中的类型、值、能力头和错误名，再与 CLI 或 JDBC 输出比较 |

这个例子没有文件输入。如果替换成外部表后才出现问题，先用固定快照验证[字段映射、扫描与提交](../development/iceberg.md)。

## 区分应用、协调和执行

[进程库](../../../../../novarocks/server/process/src/)启动角色，[FE](../../../../../novarocks/server/coordinator/src/)连接本角色的服务。
[查询准备](../../../../../novarocks/query/statements/src/preparation/)先冻结静态计划。放置得到 Worker 快照后，
[执行投影](../../../../../novarocks/query/statements/src/coordination/projection.rs)按原绑定交出 Split、凭据和 Root，
[协议宿主](../../../../../novarocks/coordination/host/src/runtime/)推进同一次执行的发送和关闭。

- [原语句](../../../../../novarocks/query/statements/src/service/statement_session/statement_action.rs)接收已分类操作。普通读取、创建表、写入和维护有各自的结果与外部效果。排队和许可从[语句准入](../../../../../novarocks/query/admission/src/admission.rs)追踪。结果位置和字节由[结果窗口](../../../../../novarocks/query/results/src/result_window.rs)随持有者归还。
- [逻辑执行](../../../../../novarocks/coordination/logical-execution/src/)管理一次执行的启动、失败和结论，[attempt](../../../../../novarocks/coordination/attempt/src/)处理一轮协议决策。[协调执行器](../../../../../novarocks/coordination/host/src/execution/executor/)落实动作并带回事实。要区分已计划动作、实际发送和对端确认。
- [BE 的 RPC 接收](../../../../../novarocks/rpc/worker/src/)处理协议和请求预检，[Worker 执行](../../../../../novarocks/execution/worker/src/)负责计划包与 BE 本地绑定。[Worker](../../../../../novarocks/coordination/worker/src/)管理参与和每个 Task 的生命周期。一个 Task 可以运行多条流水线，`driver` 指执行流水线的驱动，不等同于进程、任务或网络连接。
- [执行类型](../../../../../novarocks/execution/types/src/)保存双方必须一致的声明，[执行内核](../../../../../novarocks/execution/kernel/src/)处理数据批次。协议生成类型留在适配边界。

## 为什么要同时看终页和进程

[HTTP 练习](../../user-guide/clients/http.md)可复现首个结果页、终页和取消。客户端可以先取得所有结果，后台仍在清理。排查资源问题时用原始 ID 对齐 `releaseReason`、Task 终态、缓冲占用和服务退出。写入还要单独核对表是否已发布。检查点和异常处理见[执行职责](application-domains.md)。
