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

# 修改优化规则、计划包或执行算子

[架构](../architecture/README.md) · [计划包约束](compiled-package-admission.md) · [类型边界](typed-execution-types.md)

用[内连接非空推导](join-rule-practice.md)练习从规则测试追到真实计划。

## 先判定是结果问题还是计划问题

```sql
WITH l(k,v) AS (VALUES (1,10),(2,20),(3,30)),
     r(k,w) AS (VALUES (1,100),(2,200),(2,250))
SELECT l.k, l.v, r.w FROM l LEFT JOIN r ON l.k = r.k
ORDER BY l.k, r.w;
```

预期是 (1,10,100)、(2,20,200)、(2,20,250)、(3,30,NULL)。把连接改成 INNER 后只应少最后一行。将右表按键去重会改变第二个键的匹配数。这个例子可以检查外连接补空、重复行和排序。需要研究读表成本时再用[有实际文件和统计的例子](../../user-guide/performance/README.md)。

## 沿着一个修改点检查

| 打算改什么 | 切入位置 | 要继续核对的部分 |
|---|---|---|
| 新增等价改写 | [改写规则](../../../../../novarocks/sql/planner/src/optimizer/rewrite/rules/)和[候选规则](../../../../../novarocks/sql/planner/src/optimizer/cascades_rules/) | 规则前置条件、输出列身份、可空性、错误求值、是否丢失或重复行 |
| 调整计划选择 | [统计估算](../../../../../novarocks/sql/planner/src/optimizer/estimate/)和[代价](../../../../../novarocks/sql/planner/src/optimizer/cost.rs) | 基数、选择率、分布属性、广播接收节点和每节点可用资源 |
| 增加物理信息 | [规划器物理计划](../../../../../novarocks/sql/planner/src/planner/physical/)、[计划定义](../../../../../novarocks/execution/physical-plan/src/)、[表达式根](../../../../../novarocks/execution/physical-plan/src/node_roots.rs) | 构造与校验、输入布局、类型和表达式的实际使用位置 |
| 改变序列化 | [FE 编码](../../../../../novarocks/server/coordinator/src/query_execution/physical_encoding.rs)、[计划编解码](../../../../../novarocks/execution/plan-codec/src/physical_package_v2/)、[协议定义](../../../../../idl/novarocks/physical_package_v2.proto) | 合法计划往返、错误引用、边界和拒绝行为。保留已预留的字段编号 |
| 改变执行 | [BE 绑定](../../../../../novarocks/execution/worker/src/worker_task_execution/compiled_package.rs)、[本地 Join 编译](../../../../../novarocks/execution/local-compiler/src/join.rs)、[Join 流水线](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/compiled_join.rs) | 输入顺序、构建侧和探测侧、空输入与批次结束、取消、缓冲寿命与退出 |

只改候选代价时，先在规划器解释结果。只有新的语义事实需要跨进程传递时，才需要继续修改计划包。对传输或内存布局的调整还要查看[内存边界](memory-boundary.md)。

## 为什么打开 Join 重排却看不到变化

打开[重排入口](../../../../../novarocks/sql/planner/src/optimizer/join_reorder.rs)，从 `reorder_joins` 看起。

1. `find_regions` 从根向下划定可以重排的区域。外连接、半连接和聚合都是边界，两侧各自成段。内连接之间的投影可以穿过，它计算的列移到所读的那个输入上。读取多个输入的计算列、非确定函数和内部断言仍是边界。SQL 中表名出现的次数未必等于一个区域的输入数。上面的 LEFT JOIN 是保护结果语义的例子，不能用来证明内连接会重排。
2. 每个区域根最多有两种划分，`Crossing` 穿过投影，`AsWritten` 把投影都当作边界。两种都枚举，根统计取较小的估值。每种划分得到一个 `RegionOutcome`。`TooFewInputs` 表示不足三个输入，`MissingBaseRows` 表示有输入缺少行数，此时从根连接的两侧继续划定区域。先定位[统计来源](../../../../../novarocks/connector/iceberg/src/stats_loader.rs)，会话开关不能补足缺少的统计。
3. 输入数达到 `max_reordered_joins` 加一时，剩余部分作为一个输入，跨段的顺序不会出现。
4. `Enumerated` 只说明候选已经进入 Memo。对照实际胜出的计划、输入行数和执行耗时。只在候选生成处停下无法解释为什么某棵树最终胜出。

连接条件怎样分配到每一步、同一组输入取哪个行数，见 [ADR-0386](../../../../adr/ADR-0386-enumerate-connected-join-splits-in-the-memo.md)。

继续按 [SSB Q2.1 对照实验](../../user-guide/performance/ssb.md)固定数据，记录重排策略、Join 树和构建侧。检查结果时使用相同的基线和排序。诊断用的会话设置应在实验后恢复。

## 为新行为选测试

- 优化器规则同时给出匹配和不能改写的例子。验证目标关系以及实际的列和重复次数，不要仅匹配一整段带动态编号的计划文本。
- 计划包或本地编译改动要加入错误输入，确认失败发生在预期的边界。已有 [Join 本地编译测试](../../../../../novarocks/execution/local-compiler/tests/it/join.rs)和[流水线测试](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/compiled_join_tests.rs)可作入口。
- 涉及跨 BE 的分发、过滤器或数据交换时，保留独立 1 FE + 3 BE 证据。观察实际任务与接收方。不要从本机组合进程的通过结果推断分布式行为。
