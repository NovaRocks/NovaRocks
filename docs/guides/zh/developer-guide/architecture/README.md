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

# 沿查询定位实现

[从两行结果追到执行模块](join.md) · [扩展接口与边界](../development/extensions.md)

[开发者手册](../README.md) · [应用领域与执行所有权](application-domains.md) · [架构决策](../../../../adr/README.md)

以[按地区汇总销售额](../../user-guide/overview/README.md#一条查询如何读取数据)为例。先确定哪一步首次偏离预期。

| 问题 | 起点 | 继续追踪 |
|---|---|---|
| 客户端是否拿到最终结果？ | [Trino HTTP](../../../../../novarocks/query/trino-http/src/) | 请求身份、分页和终页确认，区分传输错误与语句失败 |
| SQL 为何被拒绝？ | [语法](../../../../../novarocks/sql/parser/src/) → [语句准入](../../../../../novarocks/query/statements/src/sql/trino_admission.rs) | 核对 AST、名称解析、类型和支持的行为 |
| 为什么采用这个计划？ | [优化器](../../../../../novarocks/sql/planner/src/optimizer/) → [分布式规划](../../../../../novarocks/sql/planner/src/planner/distributed/) | 比较输入统计、物理计划和 fragment 划分 |
| 谁决定语句结果？ | [原语句](../../../../../novarocks/query/statements/src/service/) → [目录](../../../../../novarocks/catalog/service/src/)、[写入](../../../../../novarocks/query/table-write/src/)、[统计](../../../../../novarocks/query/statistics/src/)、[维护](../../../../../novarocks/maintenance/) | 区分计算完成、真实发布与终页结算 |
| 任务发给了哪台 BE？ | [协调与放置](../../../../../novarocks/coordination/host/src/) → [FE 调用](../../../../../novarocks/rpc/coordinator/src/) → [BE 接收](../../../../../novarocks/rpc/worker/src/) → [Worker](../../../../../novarocks/coordination/worker/src/) | 查看节点资格、计划包和任务准入，区分协议确认与实际退出 |
| 文件读错还是计算错误？ | [Iceberg](../../../../../novarocks/connector/iceberg/src/) → [本地编译](../../../../../novarocks/execution/local-compiler/src/)和[执行流水线](../../../../../novarocks/execution/kernel/src/exec/pipeline/) | 按表快照、列映射、表达式输入和算子输出逐段核对 |
| 谁持有资源？ | [语句准入](../../../../../novarocks/query/admission/src/)、[结果窗口](../../../../../novarocks/query/results/src/)与[内存](../../../../../novarocks/resource/memory/src/) | 追到具体查询或 Task 的申请、保留和归还 |

用[可复现的请求](request.md)分别跟踪成功结果和行错误。准备修改时，按[计划与执行](../development/plans.md)核对跨层影响。

## 用一个 Join 解释优化器入口

[SSB Q2.1](../../user-guide/performance/ssb.md) 中，事实表和三个维表构成四个输入。先看[会话选项](../../../../../novarocks/sql/planner/src/optimizer/options.rs)如何传入[连接重排](../../../../../novarocks/sql/planner/src/optimizer/join_reorder.rs)。

`find_regions` 把这四个输入划进同一个区域，三个维表都只与事实表有连接边。`reorder_joins` 为每个连通的输入子集登记一个组，再为每种切分登记一条连接，共 12 种切分。左右方向和数据分布由后续规则与代价搜索决定。继续查[统计估算](../../../../../novarocks/sql/planner/src/optimizer/estimate/)和[代价计算](../../../../../novarocks/sql/planner/src/optimizer/cost.rs)。候选发生变化不保证最终计划改变，结论要用实际计划和结果核对。

跨模块调整前，阅读[应用职责](application-domains.md)和对应的[开发边界](../development/README.md#其他模块)。
