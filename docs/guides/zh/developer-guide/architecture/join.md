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
| POST 已返回，未出现执行活动 | HTTP 登记语句、创建分页地址。首次取页后解析并确定语句期限，获得原语句许可后才查表 | [HTTP driver](../../../../../novarocks/query/trino-http/src/driver.rs)、[语句准入](../../../../../novarocks/query/admission/src/admission.rs)、[Session 控制](../../../../../novarocks/query/statements/src/session_control.rs) |
| 语法或名字错误 | 文本变为有位置信息的语法树，经准入、名称和类型分析得到绑定。分别定位 `l.k` 和 `r.k`，表别名改变合法限定名 | [文法](../../../../../novarocks/sql/parser/src/)、[语句入口](../../../../../novarocks/query/statements/src/sql/trino_admission.rs)、[分析器](../../../../../novarocks/sql/planner/src/analyzer/) |
| SQL 相同但连接树变化 | 表定义、列统计、约束和会话参与逻辑改写与物理选择。先查看 join 类型、连接键和真正的两侧关系 | [重写](../../../../../novarocks/sql/planner/src/optimizer/rewrite/rules/)、[候选规则](../../../../../novarocks/sql/planner/src/optimizer/cascades_rules/)、[代价](../../../../../novarocks/sql/planner/src/optimizer/cost.rs) |
| 片段或边不对 | 完成物理计划并划分片段，显式记录分发、交换列和过滤通道。`ORDER BY` 还需要最终汇集与排序 | [分布式计划](../../../../../novarocks/sql/planner/src/planner/distributed/)、[过滤图](../../../../../novarocks/sql/planner/src/planner/runtime_filter/) |
| FE 展示正确，BE 准备失败 | FE 将完成的计划在 `encode_completed_packages` 编成冻结包。RPC 先检查载体，BE 接管后在准备期解码、核对类型和目录、编译本地程序 | [FE 编码](../../../../../novarocks/query/statements/src/preparation/physical_encoding.rs)、[包校验](../../../../../novarocks/execution/plan-codec/src/physical_package_v2/)、[准入](../../../../../novarocks/rpc/worker/src/static_package_admission.rs)、[本地解释](../../../../../novarocks/execution/worker/src/worker_task_execution/compiled_package.rs) |
| 节点无数据或结果错误 | 读取绑定到实际 Task 的分片和本地 Catalog，构建、探测、交换及表达式处理列批。按相同节点和任务核对输入、输出和 NULL | [扫描绑定](../../../../../novarocks/execution/worker/src/compiled_scan_binding.rs)、[Iceberg](../../../../../novarocks/connector/iceberg/src/)、[流水线](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/) |
| 计算已有两行，客户端却少一行 | FE 仍须保存、发送并在允许范围内重放结果页。核对行数、类型、原页与终页错误 | [分页登记与结算](../../../../../novarocks/query/trino-http/src/registry.rs)、[正文写出](../../../../../novarocks/query/trino-http/src/body.rs)、[客户端观察](../../user-guide/clients/pages.md) |

## 具体跟踪三条边

本次小表实验中 r 侧广播，l 侧扫描，连接后向单个接收端汇集。换版本或统计后按实际计划重新确定方向。不能用 SQL 左右书写顺序代替物理输入。

1. **构建输入。** 先在 `EDGE GRAPH` 找发送 r.k 与 r.v 的广播边。进 [join.rs](../../../../../novarocks/execution/local-compiler/src/join.rs) 看 `orient_join` 和 `shape_join_with_creation`。到 [build_hash_join](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/compiled_join.rs) 对照实际构建和探测位置。若键正确而结果列反了，优先核对方向变化后的输出投影。
2. **过滤通道。** 当 `RUNTIME FILTER GRAPH` 给出 r.k 的生产端和 l.k 的消费端时，沿[放置条件](../../../../../novarocks/sql/planner/src/planner/physical/runtime_filter_placement.rs)、[本地编译](../../../../../novarocks/execution/local-compiler/src/runtime_filter.rs)、[绑定](../../../../../novarocks/execution/worker/src/compiled_runtime_filter.rs)追踪。过滤掉 l.k=3 的一次实际统计为 `3 → 2`。关闭通道后同一个内连接仍应自己排除 3 和 4。若关闭后结果变了，先定位语义差异。
3. **结果汇集。** 追踪 [exchange](../../../../../novarocks/execution/local-compiler/src/exchange.rs) 及 [sort](../../../../../novarocks/execution/local-compiler/src/sort.rs)。最后按 l.k 排序的结果是两行。用 `count(*)` 代替后会改变投影和聚合，也可能移除排序。需要排查这一段时保留原投影。

## 把这两行追到实际进程

以 `788d6ab9c4` 为例。在本机独立 1 FE + 3 BE、四端装好 lake 的环境中，按[共用实验条件](../../user-guide/performance/README.md#共用实验条件)进入空的练习 Schema。先用唯一键，再补行得到[双侧重复键](../../user-guide/performance/join-order.md)的数据。用[逐页示例](../../user-guide/clients/pages.md)发送每一条 SELECT 或 EXPLAIN，记录首个 JSON 的 `id`，持续取页到终态。使用未限定名称时带上 `X-Trino-Catalog` 和 `X-Trino-Schema`。

```sql
CREATE TABLE sales (k INTEGER,v INTEGER);
CREATE TABLE sales_copy (k INTEGER,v INTEGER);
INSERT INTO sales VALUES (1,10),(2,20),(3,30);
INSERT INTO sales_copy VALUES (1,100),(2,200),(4,400);
SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k ORDER BY l.k,l.v,r.v;
EXPLAIN (TYPE DISTRIBUTED) SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k ORDER BY l.k,l.v,r.v;
EXPLAIN ANALYZE SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k ORDER BY l.k,l.v,r.v;
```

用有读取权限的本地测试用户。设置 `FE` 为当前 FE 的 HTTP 地址，`TRINO_USER` 与提交者相同，`QID` 取普通 SELECT 的真实 ID，`FE_LOG` 指向该 FE 服务日志，`OUT` 指向本请求独占的空目录。保留原始详情时注意其中的 SQL。若部署有认证，沿用同一安全连接。

```bash
curl -fsS -H "X-Trino-User: $TRINO_USER" "$FE/v1/query/$QID" > "$OUT/detail.json"
curl -fsS -H "X-Trino-User: $TRINO_USER" "$FE/novarocks/v1/workers" > "$OUT/workers.json"
jq '{queryId,state,executions:.nova.executions}' "$OUT/detail.json"
jq -r '.stages.stages[]? | .stageId as $s | .tasks[] |
  [$s,.nova.taskId,.taskStatus.state,.nova.workerProcessId] | @tsv' "$OUT/detail.json"
jq -r '.workers[] | [.node_id,.process_id] | @tsv' "$OUT/workers.json"
grep -F "client_query_id=$QID" "$FE_LOG"
```

本次 SELECT 的 `20261219_170055_00007_upckq` 对应 FE 两条身份日志。先核 `Trino statement logical query identity` 的 `query_id` 与 `nova.executions[].executionId` 同为 `be2c9bb4-0af9-f5b3-0000-000000000004`，再核 `Trino statement execution identity` 的 `attempt_id=1`。该次详情的 `attempts[].edges` 显示 stage .3 到 .2 的目标节点 1、.2 到 .1 的目标节点 0。任务全部 FINISHED。

上面的编号来自当时的构建，`stageId` 用的是内部编号。现在 `stages` 和输出执行的 `attempts[].edges` 都从根阶段起编，根为 `.0`，规则见 [ADR-0476](../../../../adr/ADR-0476-number-public-stages-from-the-root-of-the-plan.md)。日志仍用内部编号。对照日志前，先从同一阶段的 `.stages.stages[].nova.stageId` 和 Task 的 `.nova.taskId` 换算，不要按差值推算。

| 原请求 stage | Task → 节点 | 证据边界 |
| --- | --- | --- |
| .3 | 5 → be1，6 → be2，7 → be3 | 用 workerProcessId 与 process_id 相等关联，本次节点名均带 demo- 前缀 |
| .2 | 2 → be1，3 → be2，4 → be3 | 接到 .3 的输入，向 .1 发布 |
| .1 | 1 → be2 | 根在 be2，客户端仍从 FE 取结果 |

同次普通 EXPLAIN 的 ID 尾段为 `00008_upckq`，无执行 stage。分析请求尾段 `00009_upckq` 有三段，展示广播、`RuntimeFilterApply 3 → 2` 和 Join 后发送 2 行。后两份是复跑证据，不能拿分析请求的 Task 套到原 ID。重启后进程身份会变。错过关联窗口时保留缺口，重新采一轮。不要按日志行相邻、端口或 stage 编号猜测。

## 在哪一层停下来

下表给出可搜索的函数。开发构建需要行号时，保留调试信息，先在对应角色按文件和函数下断点。运行中停住线程会影响心跳和期限，单次只核一个边界。附加进程时用本机服务记录的 PID，先核监听地址和进程启动代次。断点检查是复查办法，下面没有把内部字段写成默认日志。

| 从前到后 | 可定位的入口 | 输入与要核对的结果 |
| --- | --- | --- |
| 受理和首次取页 | `registry.rs` 的 `register`、`driver.rs` 的 `run`，`queue_original_query` | 原文本与用户 → 客户端 ID、排队后会话。尚未取得许可时不期待有扫描 |
| 文法和名字 | `parse_statement`、`admit_trino_statement`、`resolve_expr.rs` 的 `analyze_expr` | 列限定名 → 两个不同关系的整型 k。若取错 v，先核别名和绑定 |
| 优化与切片 | `optimize_with_root_property`、[分布式降级](../../../../../novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs)的 `lower_final_physical_plan_with_connector_reads` | 已绑定的等值条件 → 物理输入顺序、交换分布、输出三列及排序 |
| FE 编码和 BE 准备 | `encode_completed_packages`、`admit_create`、`compile_body` | 片段 → 冻结包 → 受检的本地程序。核目标 Task、计划版本和输入端口。接管成功不保证编译已完成 |
| 扫描与连接 | `bind_compiled_scans`、`orient_join`、`build_hash_join` | 本地 Catalog、分片和连接键 → 构建侧与探测侧。若少了键 2，先核扫描和运行时过滤，再核匹配 |
| 交换和结果 | [交换绑定](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs)的 `validate_compiled_exchange_bindings`、`driver.rs` 的 `append`、`registry.rs` 的 `reconcile` | 单个接收端的输入 → 输出列顺序、数据页、终页。核对原始 JSON 后再看客户端显示 |

公开详情只给部分边和任务身份。要验证内部片段或表达式对应关系，用同一执行的计划版本、Task、节点与端口在上述入口核对，不能把调试器内的编号假设为 HTTP 字段。

## 让两行变成五行

```sql
INSERT INTO sales VALUES (2,21);
INSERT INTO sales_copy VALUES (2,201);
```

原样重跑上面三条查询，保留新 ID。本次普通查询尾段 `00012_upckq`，相同的三列整数，多出的三行都在键 2。先按列值检查四对组合是否恰为 `(20,200)`、`(20,201)`、`(21,200)`、`(21,201)`，再核两侧各有两个键 2。新增结果在输入就可以解释，无需改 Join 或在结果端加 DISTINCT。若原始 JSON 有五行而程序只有两行，优先查取页和按键覆盖。只删自己的练习表，清理后重建就能回到两行起点。

```sql
DROP TABLE sales_copy;
DROP TABLE sales;
```

## 取消时保留的三类证据

用[排队演练](../../user-guide/administration/queue.md)取得客户端 ID，按同一 FE 日志找到逻辑查询 ID。先看[取消裁决](../../../../../novarocks/query/statements/src/cancellation/decision.rs)的首因、代次与已知外部效果，再看[协调执行器](../../../../../novarocks/coordination/host/src/execution/executor/)如何派发决定并保留原始反馈。读请求、写入和发布各自有业务结束条件。BE 任务的停止、HTTP 终页和后台工作真实退出要分别取证。

不要根据 `DELETE` 成功自行重发写入，也不要在 RPC 层把未收到确认的操作当成没有执行。涉及发布时进入[写入与核验](../development/iceberg.md)。只有旧端口已释放、进程已退出且检查过最终超时标记，才能说明本次进程的停机情况。
