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

# 一次等值连接从提交到终页

[架构](README.md) · [请求与失败](request.md) · [修改计划或算子](../development/plans.md)

用[同一条两表查询](../../user-guide/performance/walkthrough.md#一个投影三次独立请求)练习定位。输入键分别是 1、2、3 和 1、2、4，按键返回两行 `(1,10,100)` 和 `(2,20,200)`。保留三个独立 ID，分别对应 SELECT、EXPLAIN 和 EXPLAIN ANALYZE。先验证行与列，再判断是估算、计划、执行，还是客户端投影发生了变化。

## 从结果往前找到责任模块

| 观察点 | 输入怎样成为输出 | 从哪里跟进 |
|---|---|---|
| POST 已返回，未出现执行活动 | HTTP 登记语句、创建分页地址。首次取页后解析并确定语句期限，获得原语句许可后才查表 | [HTTP driver](../../../../../novarocks/query/trino-http/src/driver.rs)、[资源组](../../../../../novarocks/resource/workload-control/src/admission.rs)、[Session 控制](../../../../../novarocks/query/statements/src/session_control.rs) |
| 语法或名字错误 | 文本变为有位置信息的语法树，经准入、名称和类型分析得到绑定。分别定位 `l.k` 和 `r.k`，表别名改变合法限定名 | [文法](../../../../../novarocks/sql/parser/src/)、[语句入口](../../../../../novarocks/query/statements/src/sql/trino_admission.rs)、[分析器](../../../../../novarocks/sql/planner/src/analyzer/) |
| SQL 相同但连接树变化 | 表定义、列统计、约束和会话参与逻辑改写与物理选择。先查看 join 类型、连接键和真正的两侧关系 | [重写](../../../../../novarocks/sql/planner/src/optimizer/rewrite/rules/)、[候选规则](../../../../../novarocks/sql/planner/src/optimizer/cascades_rules/)、[代价](../../../../../novarocks/sql/planner/src/optimizer/cost.rs) |
| 片段或边不对 | 完成物理计划并划分片段，显式记录分发、交换列和过滤通道。`ORDER BY` 还需要最终汇集与排序 | [分布式计划](../../../../../novarocks/sql/planner/src/planner/distributed/)、[过滤图](../../../../../novarocks/sql/planner/src/planner/runtime_filter/) |
| FE 展示正确，BE 准备失败 | FE 将完成的计划在 `encode_completed_packages` 编成冻结包。RPC 先检查载体，BE 接管后在准备期解码、核对类型和目录、编译本地程序 | [FE 编码](../../../../../novarocks/server/coordinator/src/query_execution/physical_encoding.rs)、[包校验](../../../../../novarocks/execution/plan-codec/src/physical_package_v2/)、[准入](../../../../../novarocks/rpc/worker/src/static_package_admission.rs)、[本地解释](../../../../../novarocks/execution/worker/src/worker_task_execution/compiled_package.rs) |
| 节点无数据或结果错误 | 读取绑定到实际 Task 的分片和本地 Catalog，构建、探测、交换及表达式处理列批。按相同节点和任务核对输入、输出和 NULL | [扫描绑定](../../../../../novarocks/execution/worker/src/compiled_scan_binding.rs)、[Iceberg](../../../../../novarocks/connector/iceberg/src/)、[流水线](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/) |
| 计算已有两行，客户端却少一行 | FE 仍须保存、发送并在允许范围内重放结果页。核对行数、类型、原页与终页错误 | [分页登记与结算](../../../../../novarocks/query/trino-http/src/registry.rs)、[正文写出](../../../../../novarocks/query/trino-http/src/body.rs)、[客户端观察](../../user-guide/clients/pages.md) |

## 具体跟踪三条边

本次小表实验中 r 侧广播，l 侧扫描，连接后向单个接收端汇集。换版本或统计后按实际计划重新确定方向。不能用 SQL 左右书写顺序代替物理输入。

1. **构建输入。** 先在 `EDGE GRAPH` 找发送 r.k 与 r.v 的广播边。进 [join.rs](../../../../../novarocks/execution/local-compiler/src/join.rs) 看 `orient_join` 和 `shape_join_with_creation`。到 [build_hash_join](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/compiled_join.rs) 对照实际构建和探测位置。若键正确而结果列反了，优先核对方向变化后的输出投影。
2. **过滤通道。** 当 `RUNTIME FILTER GRAPH` 给出 r.k 的生产端和 l.k 的消费端时，沿[放置条件](../../../../../novarocks/sql/planner/src/planner/physical/runtime_filter_placement.rs)、[本地编译](../../../../../novarocks/execution/local-compiler/src/runtime_filter.rs)、[绑定](../../../../../novarocks/execution/worker/src/compiled_runtime_filter.rs)追踪。过滤掉 l.k=3 的一次实际统计为 `3 → 2`。关闭通道后同一个内连接仍应自己排除 3 和 4。若关闭后结果变了，先定位语义差异。
3. **结果汇集。** 追踪 [exchange](../../../../../novarocks/execution/local-compiler/src/exchange.rs) 及 [sort](../../../../../novarocks/execution/local-compiler/src/sort.rs)。最后按 l.k 排序的结果是两行。用 `count(*)` 代替后会改变投影和聚合，也可能移除排序。需要排查这一段时保留原投影。

## 取消时保留的三类证据

用[排队演练](../../user-guide/administration/queue.md)取得客户端 ID，按同一 FE 日志找到逻辑查询 ID。先看[取消裁决](../../../../../novarocks/query/statements/src/cancellation/decision.rs)的首因、代次与已知外部效果，再看[协调执行器](../../../../../novarocks/query/statements/src/coordination/executor/)如何派发决定并保留原始反馈。读请求、写入和发布各自有业务结束条件。BE 任务的停止、HTTP 终页和后台工作真实退出要分别取证。

不要根据 `DELETE` 成功自行重发写入，也不要在 RPC 层把未收到确认的操作当成没有执行。涉及发布时进入[写入与核验](../development/iceberg.md)。只有旧端口已释放、进程已退出且检查过最终超时标记，才能说明本次进程的停机情况。
