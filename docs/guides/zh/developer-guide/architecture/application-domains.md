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

# 应用领域与执行所有权

本文是修改 NovaRocks FE/BE 应用层时的入口指南。它说明谁拥有可变
状态、谁决定重试、谁交付结果、谁收敛资源；它不是 wire 协议或 Connector
实现指南。架构裁决以 [ADR-0144](../../../../adr/ADR-0144-application-domains-follow-stable-ownership-seams.md)、
[ADR-0145](../../../../adr/ADR-0145-freeze-query-semantics-before-attempt-access.md)、
[ADR-0161](../../../../adr/ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md)、
[ADR-0198](../../../../adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md)、
[ADR-0340](../../../../adr/ADR-0340-query-failure-isolation-and-bounded-waits.md) 和
[ADR-0147](../../../../adr/ADR-0147-process-local-work-governance-separates-responsibility-and-resources.md)
为准；节点执行与连接器命名遵循 [ADR-0352](../../../../adr/ADR-0352-name-node-execution-connector-bindings-and-operators.md)，句柄规则遵循 [ADR-0216](../../../../adr/ADR-0216-execution-vocabulary-participation-task-and-handles.md)。
Task 的 wire/lifecycle、创建载体、按 identity 重放与一次激活以 ADR-0161 为准。
ADR-0198 的统一执行契约已接受；源码索引反映旧同步协调路径退役后的组合，
不构成整族分布式验收或最终验证完成证明。ADR 保持 implementation pending，已记录失败仍须单独处置。

当前入口可从 `novarocks/server/coordinator/src/query/statement_action.rs` 的稳定语句 custody，
`read_action.rs`、`write_action.rs`、`mutation_action.rs` 和 `ctas_action.rs` 的实际 Action，以及
`statement_computation.rs`、`statement_publication.rs` 的共享接缝核对。Query Application 的
`coordination/supervisor.rs` 保管原语句监督和后台工作。[执行协调](../../../../../novarocks/coordination/host/src/)保管每段执行的登记、安装和退出。Frontend 的
Connector rewrite session 保管在 `query_execution/distributed_rewrite.rs`，空的
`QueryExecutionService` 及其注入链已退役。
原 credentials、RF 与 Profile 的共享事实/作者仍由实际消费者保留。
Statistics 的 Action 与只读入口在 Frontend 的
`statistics/{application,attempt_executor,service,read,publication}.rs`：ANALYZE 在同一语句的 Internal Root、
冻结会话设置与 query permit 下 capture、计算并发布；首次 capture 的完整 binding 原样交给 attempt，
不建立后台 job 或串行 worker，不移交许可。空表无统计产物时成功完成但不发布 Puffin。`query_execution/internal_result_cpu/scoped_statistics.rs` 持封闭 scoped CPU source，
`query_execution/statistics/preparation.rs` 保留原准备访问，`query_execution/internal_consumer/decoded.rs`
在 Ready payload 移交前取得原 statement retention。

维护 SQL 的实际 Action 选择位于 `query/maintenance_action.rs`；OPTIMIZE 复用
`query_execution/maintenance/rewrite_job/direct.rs` 的原语句重写作者，Cleanup 原来源在
`query_execution/maintenance/cleanup_action.rs`，共享产品算法仍在
`novarocks/maintenance/tables/src/product.rs`。`query/mv_action.rs` 保管同 SQL Root 的多步骤 MV
编排，数据步骤借共享分布式计算，控制/publication 由相应原 Source 推进；
`query/mv_read_action.rs` 保只读 EXPLAIN 与原本地结果交接；MV 状态由类型化系统表 Source 提供。FE 的
[Coordinator MV 服务](../../../../../novarocks/server/coordinator/src/mv/service.rs)组合改写、Connector 激活和[领域服务](../../../../../novarocks/maintenance/mv/src/service.rs)。
[进程内改写索引](../../../../../novarocks/maintenance/mv/src/rewrite_index.rs)保存候选，使用时仍须按本条语句验证湖上状态。

未触及的 CALL/Host 辅助入口不在此处承诺全域异步完成；最终分布式接线、全工作区验证和
失败处置仍须逐项取证。

## 先判定 owner，再选 crate

同一份数据被多个地方读取，不表示它有多个 owner。修改前先回答：谁能改变它、
谁决定失败是否可恢复、谁必须在终态后继续等待实际停止、谁对外宣布结果。语句持有准入许可并决定业务结果。一次语句可依次启动多段执行，每段都有独立的 Task 图、交付与退出记录。
分工见 [ADR-0417](../../../../adr/ADR-0417-separate-coordination-from-statements-and-worker-execution.md)。

| 领域 | 责任归属 | 可以拥有 | 不可以拥有 |
| --- | --- | --- | --- |
| Execution Contract | `novarocks-execution-types` | 不可变 identity、descriptor、operation、receipt 与纯验证 | registry、重试循环、资源 owner、transport 或执行 kernel |
| Coordination Contract | `novarocks-coordination-types` | FE owner 之间实际共用的身份、时间、消息与中立事实 | Tokio、运行资源、领域载荷、任意 callback 或恢复算法 |
| Query Application | `novarocks-query` | 语句观察、准备、原许可、首因和业务结算 | 运行执行写者、协议重试或直接驱动 RPC |
| 执行协调 | `novarocks-coordination` | 每段执行的监督、写者、成员、内存、Root 交付及最终统计 | SQL、Session、具体 Connector、执行内核与 RPC 编解码 |
| Frontend Application | `novarocks-coordinator` | FE 装配、领域就绪证明、发布和具体端口绑定 | BE Task 登记、第二套执行策略或 Connector 提交结论 |
| Worker 决策 | `novarocks-worker-decisions` | 按显式时间和输入决定节点执行与 Task 的接管、重放、结论和保留 | 运行时、线程、资源与 RPC 应答发送 |
| Worker | `novarocks-worker` | BE 的路由目录、节点写者、入站围栏、准备队列、作业受理与退出监督 | FE 的恢复策略、编译或产品状态 |
| Worker 执行 | `novarocks-worker-execution` | 安装共享材料、编译和运行 Task、按原登记保管节点数据 | Task 协议裁决、FE 调度或 RPC 监听 |
| 协调运行时 | `novarocks-coordination-runtime` | 角色的协调线程、作业调度与退出收取 | 查询语义、协议状态与失败裁决 |
| 语句上下文 | `novarocks-statement-context` | 原语句期限、取消通知和累计用量 | SQL 语义、执行调度和协议交付 |
| Query Admission | `novarocks-query-admission` | 语句排队、授予、取消与成功共用的决定 | 结果引用、业务发布和执行作业 |
| Query Results | `novarocks-query-results` | 结果窗口和实际保留字节 | 准入策略、终页交付和后台调度 |
| Catalog Application | `novarocks-catalog` | 长期 Catalog generation 与退休 | 查询局部 compiler 映射或 Connector execution instance |
| 产品应用 | MV、Maintenance 产品与 Frontend statistics 模块 | 业务状态、外部效果、发布与业务恢复决定 | 原语句的准入与执行协议决定 |
| RPC/Trino adapter | `novarocks-coordinator-rpc`、`novarocks-worker-rpc`、`novarocks-rpc-transport`、`novarocks-trino-http` | wire/协议 decode、encode、连接与 transport 事实 | 领域业务 policy 或全局 service locator |
| Server | `novarocks-server` | 配置验证、唯一 owner 构造、窄 handle 注入与逆序 shutdown | SQL/Task wire 的业务解释或查询执行 policy |

依赖方向向政策内侧：产品与角色 adapter 依赖通用应用契约，Server 依赖并组合它们；
Query Application 不反向依赖产品、Frontend、Backend、adapter、wire codec 或 Server。
不要以 optional port、全局 registry、万能 `AppState`、兼容 facade 或双向 callback
掩盖循环依赖。出现循环时，先重新核对 owner，或将 consumer port 定义在 policy owner
一侧。

## 一次逻辑执行不等于一次 attempt

查询的 SQL 语义和执行资源有不同生命周期。准备阶段可以在一个有界 request scope 内
交替进行观察、纯编译与 Connector negotiation；只有 exact binding、输出契约、残余责任、
恢复模式和资源需求全部确定后，才能冻结 `FrozenExecutionDescription`。冻结描述和静态
Task template 不携带 endpoint、placement、Task identity、credential、Catalog generation pin、split
source 或可回调的重新观察逻辑。

| 阶段 | owner 的事实 | 禁止的捷径 |
| --- | --- | --- |
| 观察与准备 | exact object binding、MV/统计候选、协商结果、FE metadata principal | 借用未来 attempt 的数据凭据或 Worker placement |
| 逻辑描述冻结 | sealed plan、输出契约、恢复政策、静态 attempt recipe | 缓存 secret、endpoint、运行 owner 或重新协商 callback |
| attempt 实例化 | 本 attempt 的 topology、admission、数据访问资格与作用域绑定、split source、Task/RF/Exchange manifest | 改写已冻结语义、重做分析/优化/MV 发现/Connector negotiation |
| Worker 收敛 | Task 的本地状态、实际停止、资源与输出事实 | 宣布逻辑执行的恢复成功，或用协议消息替代本地终态 |

`PreparedLogicalRead` 将冻结描述、静态 template 和解析后的选项以不可拆开的
move-only carrier 交给 launcher；内部计算使用 `PreparedLogicalComputation`，固定领域消费者及其
结果保管留在 Frontend，不进入共享 contract。每次 replacement 只根据冻结 recipe 重新取得本 attempt
的运行能力，并验证它仍覆盖冻结 binding；它不重新规划，也不改变输出 schema、residual
predicate 或恢复承诺。无法证明 credential/delegation 覆盖冻结对象时必须 fail closed。
纯读的 final-plan 路径在首批输出可见前保留 `RestartAttemptBeforeVisibility`；
外部效果语句不借用该恢复资格。

执行访问能力的 attempt 绑定与凭据续期的 owner 不同。attempt 验证本次对象和作用域的
执行资格；实际签名的消费节点持有进程级 `StorageAuthority`，按需取得或续期材料，并可在
等价的 catalog generation、scope 和能力路径下跨查询复用。FE 的 metadata principal
与 BE 的数据访问 principal 分开；FE 不下发执行 secret，也没有跨节点轮换屏障。见
[ADR-0151](../../../../adr/ADR-0151-credential-renewal-is-driven-by-the-consumer.md)。

外部效果会改变观察边界。执行跨过创建、提交或发布等不可逆效果后，后续 descriptor
观察必须使用新的 request/connector scope；不得让 effect 前的 catalog/metadata cache 把
effect 后的验证伪装成同一次观察。

## 本地程序与 Task 准备

表达式的独立契约在 `novarocks/scalar/expression-types/src/**`：`BoundExprSet` 保存端口、定义、
根、局部控制流、按 use 的声明和按定义的原始请求；`BoundExprSetBuilder` 负责封存与校验。
常量池保留在 constant-types，语义参数在 scalar-types，调用者显式交付环境与控制。
纯编译 crate `novarocks/scalar/expression` 从单元、环境、完整输入布局与安装函数目录产生
`CompiledExprSet`。LocalProgram 持有编译单元表，节点与 sink 按 `ProgramRootRef` 消费。
两个表达式 crate 的生产依赖止于 Functions、中立契约和 Arrow。关系调用及 writer 物化输入
使用原关系上下文，函数绑定由 wire 修订号 27 的 package 表共享。FE 的必需常量经同一纯编译
入口接受零端口单根单元，并沿原语句工作范围调用 Execution 的求值器。见
[ADR-0238](../../../../adr/ADR-0238-self-contained-expression-units-and-explicit-environments.md)。

`novarocks/execution/local-program/src/**` 定义纯 `LocalProgram`：节点、表达式、布局、sink
和 binding requirements 都是静态事实，不持有 scan、writer、Connector 或异步运行能力。
Worker 执行宿主在 `novarocks/execution/worker/src/worker_task_execution/{compiled_package,execution_host}.rs`
完成 per Task 的 package 解码、Connector 验证与能力绑定，经 `novarocks/execution/local-compiler/src/**`
产生纯程序。准确 scan/writer/exchange/sink/RF 能力与程序分别进入 Execution；
`novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs` 直接构建 compiled pipeline。
不能恢复构造用 ExecPlan 或旧解码桥，静态计划路径见 ADR-0185。

`novarocks/server/worker` 组合 Worker、执行宿主与两类监听器。FE 从 `novarocks/rpc/coordinator` 发起一次调用，
BE 在 `novarocks/rpc/worker` 按 `WorkerService` 的精确路径接收。Control 接收心跳、单页目录、内存报告与控制 Apply，
Data 接收普通 Apply、状态、结果和对等数据等其余请求。共享传输见 `novarocks/rpc/transport`，
管理 HTTP 与停机报告见 `novarocks/server/node-management`。服务端、客户端和路径探针须同版更新。
见 [ADR-0353](../../../../adr/ADR-0353-separate-worker-rpc-from-role-policy-and-execution.md)。

Worker 在 `novarocks/coordination/worker/src/coordination/` 分两级决定请求的先后。
`worker_control.rs` 管理实例的创建、排空和移除。每份节点执行有一个 Tokio 任务，
其中的写者在 `writer.rs` 按同一条队列的次序处理请求、结论提议和作业回报。
写者就地更新状态和发布回复，把耗时的更新应用与清理交给作业。即使 Split 还在应用，
写者也能先处理目的端撤回。写者失效时，`supervision.rs` 保留已提交的回复，
为该节点执行接续清理。共享控制任务损坏才触发进程停止。
见 [ADR-0378](../../../../adr/ADR-0378-run-worker-node-executions-with-one-writer.md)。

每个 `Accepted` 的 Task 由 `execution_job.rs` 中的一个执行作业负责到实际退出。
`preparation.rs` 让空闲线程按全进程入队次序取工作，同一份节点执行的多个 Task 可以并行准备。
取消尚在排队的准备会立即归还位置和字节。已经开始的准备仍要等它返回并清理。
写者先接手 Root 通道，再发布 `Installed`，准备失败只保留已接管的事实。
执行作业按写者许可启动，等 Driver 组停止，退休资源并清理接收端。
Root Task 成功退出后，节点仍能保管已发布的末页，供 FE 读取和确认。

Exchange 只有在冻结 destination 已 Installed 或准确正常撤回输入需求后才可开放；
失败不能伪装成正常撤回。每个 NodeExecution 使用一条服务端覆盖观察流。订阅携带非零
generation 与源续接修订号，跨代沿用原协调者已应用的覆盖前缀。
见 [ADR-0315](../../../../adr/ADR-0315-resume-task-observation-by-source-revision.md)。

FE 以 Create 许可决定部署窗口，Accepted 或 RPC 结果未知时保留原位置。
安装、终止证据或永久放弃才归还。成员登记不再携带准备位置。
见 [ADR-0335](../../../../adr/ADR-0335-admit-statements-once-and-release-on-consumption.md)。

这些路径说明当前所有权边界，最终验收仍须按下文分层报告实际测试证据。

## 计算就绪、语句结果与资源分别收敛

纯逻辑核心决定单次启动、失败、可见性和计算结论。每段执行的[写者与监督](../../../../../novarocks/coordination/host/src/runtime/)共享同一份状态和作业。
语句侧的 `coordination/original_exit.rs` 接收原执行失败。[执行登记](../../../../../novarocks/coordination/host/src/execution/runtime_registry.rs)移交不可推进的原件后解除对它们的等待。单项退出未决不改变 FE 就绪。
真实 Backend 工作、rows 与 ACK 的退出仍须由原持有者观察。Task 终态、ComputationReady、
领域与 Connector 确认的外部提交、语句成功分别取证。

内部结果完成解码、领域 proof 与协议事实闭合、接收方保管已预留后，才能接受一次
ComputationReady。随后领域业务可立即推进，后端收敛继续由原 owner 监督。最终统计由每段执行独立的收集作业读取，
核心只决定哪些内容可读、观察何时关闭，见 [ADR-0401](../../../../adr/ADR-0401-collect-final-statistics-in-one-job-per-execution.md)。
普通读取仍保留客户端成功 EOF 的边界。诊断缺失必须显式标注，不能阻挡已完成计算或被当作零。

同一原语句只在默认资源组排队一次。普通读在成功 EOF、原执行完成且没有未发布行后归还许可。
计数命令还需取得原领域结论。客户端仍以同一游标读取终页和重放记录。
内部计算保留实际生产者和使用者的生命周期，结果引用可晚于计算退出。CPU 作业与
BE 远端收尾各按原执行者推进。管理取消按查询 ID 和身份找到原请求。

外层语句/job 同时保存业务是否完成、实际 publication 的累计效果、剩余必要/维护义务和本地
响应交付事实。seal/NoOp 不产生虚构提交；最后一步未提交不能覆盖前一步已提交或 Unknown。
成功路径和错误路径都把这些事实传到 Trino；业务完成后晚到取消不得改成普通中断。
响应失败不撤销业务成功，本地发送成功也不证明客户端应用已收到。已发终局不可改写。

在最后一次本地准入后，业务操作沿原语句领取本次变更授权并交给传输或原生调用。
冻结时尚未交接的提交可保留 KnownUncommitted，已交接但无确定结果的步骤记为 CommitUnknown。
不同操作累计保留已知效果，不能凭取消推断已撤回或重发整条 SQL。
正确性屏障和必要领域 finalize 完成才满足对应业务成功；安全 GC 和非必要诊断可以延后，
但原对象、访问能力、删除权、容量和退出观察必须已由稳定 owner 接管。

必要业务事实在 `ConnectorWriteNeededReady` 中保留原 effect、receipt 与 finalization，
由同 canonical Arc 交给接收方和最终 completion；它不是一份深复制的提交记录。
finalization 为 Failed 仍保留真实效果，但不能宣布相应业务成功，CTAS 也不能据失败 seal
继续最终 CREATE。GC 尚未运行时为 Pending，只有真实清理观察才为 Observed。
原 Connector Future 仍留在同一个 publication Call 中，由原 Root 的残留继续推进；
会话取消或无人接成功结果也必须保留同一事实并续接原清理。NeededReady、F 实际退出与
精确库存 Disposed 分别取证，任何一个都不能代替另外两个。

## 产物保管、容量与故障域

FE 在启动写出前登记有限的未接收产物责任。BE seal 前建立稳定输出 custody 并不可回退地
撤销旧 writer 删除权；传输丢失不恢复该权力。FE 收到完整结果且 End 解码成功后，才有
完整清单并能在 FE 内交给 publication owner。这是两个本地切点，不是跨进程原子 ACK。
零结果、前缀或缺 End 时保留未决回收；即使未派发已可确定，也不能报 cleanup Complete。

原 custody 位于可丢弃 future 之外；panic 后接管原始责任，不能只剩 ID/JoinHandle 再猜造新
session。进程崩溃可能丢失清单，不承诺确定回收。分离工作不获得新的删除权。
原操作只清理其有权删除的准确对象。无表锚 CTAS 扫描已退役。
显式 `ALTER TABLE … EXECUTE remove_orphan_files` 根据原表、固定保留期、完整有效集合与目录保护
筛选候选对象。每次真实的批删或单文件调用另须取得原语句授权，见[维护指南](../../user-guide/connectors/iceberg/maintenance.md)。

资源只有实际 owner：CPU pool 拥有 worker 和队列，Transport 拥有 process/target 的
queued bytes/items，原语句保管准入许可，Query Results 观察仍活结果字节。完整 D 与原 factory
身份保留，但不再叠加工作类别或依赖域配额，也不要求逐个 SDK 对象图预付 invoice。

普通 Full 沿原队列可取消等待，同输入保持稳定且只处理一次。出队可以归还 queue 位置；
运行、结果及析构仍按原实际退出归还对应资源，超时或取消等待不证明它们退出。临时 proposal
构造 backing 与已安装资源许可分开，真实仍借用的来源保管不能提前释放。不在占满全部 worker
后等待必须由同一批 worker 执行的后继任务，也不为控制流程另起 pool 或整段 block_on。
公平推进以资源可用和依赖能够返回为条件；全部共享 worker 永久阻塞时，健康请求与结算也
可能不可用，不承诺单坏域隔离或据此推出 worker 最低数。

FE 观察缓冲、快照、内部数据、重放和响应的实际保留时间和大小。出现别名时，
最后一份实际引用退出才移除相应保留量。字节观测不产生执行或分配权限。

metadata 结算沿同 Root 原能力继续；scope、alias 或 context getter 不自行授予新资源。
Unknown 保留原 journal、未决对象和仍活数据，已实际退出的物理动作则归还原运行资源。
原 `MetadataIoAdmission` 的 actual quiescence 只有在 growth、真实 I/O 与最后 cell alias
均已退出后成立，并保留原类型化来源。普通资源拒绝、查询局部失败和实际退出分别报告。
实现迁移、实际 FE/BE 调用面和最终全工作区验证仍待完成，源码存在与局部测试不代替这些证据。

### 语句结算与本地分离

`StatementDecision` 按会话代次选定业务失败、取消或期限中的首因，并在结算时冻结外部效果。
`command_task.rs::run_command` 从开始就独立运行命令。到达最早清理截止点时，
`query_control.rs::cut_statement` 核对原登记，归还许可并解除本句会话占用。
尚未绑定 Action 时移交原任务的等待责任，已经绑定时由
`session_control/statement_action/detached.rs` 交接同一来源。借出中的 poll 返回原槽，
旧代次不能再发布结果、变更会话或领取新业务授权。

`query_reaper.rs` 继续推进仍能运行的原工作，保存无法证明退出的原件。成功后只有本地清理
受终止期限约束。正常分页背压和单纯等待远端事实不计入本地清理。
BE 的 `local_activity.rs` 只调整本地观察与排空集合，退出未决不触发提前退休。
Root 清理阶段返回 Pending 时由原完成方把结果交回原槽并唤醒，不能重复启动该阶段。
执行与内存责任持续到真实退出，见[分离工作排查](../../user-guide/administration/metrics-migration.md#按查询定位)。

## 构造、关闭与验证

Server 先验证配置、secret/connector；FE 与 BE 各自构造独立的治理和资源 owner，
再构造 Catalog、RPC capability、Worker/topology、独立 candidate reader、query core、产品
服务与协议 adapter。所有 supervisor 和失败清理路径完成注册后才开放 admission。
关闭时先停止新领取和授予。FE 依次检查未结算语句和待首次交付的终页，在原截止点内排空并关闭服务。见 [ADR-0414](../../../../adr/ADR-0414-own-statement-admission-delivery-and-execution-separately.md)。Server 独立监督[角色关闭窗口](../../user-guide/administration/lifecycle.md#启停顺序)。
all-in-one 沿用相同角色，不增加进程内直调路径。

验证必须分层报告：crate/contract guard 证明依赖和构造边界；focused test 证明具体 owner
行为；`1FE+3BE` 场景才证明产品路径。all-in-one smoke 只能补充本地反馈，不能替代
分布式验收。性能比较需要 B0 与 candidate 在相同 main、工具、fixture、配置和 workload
manifest 上分别构建和运行；不同来源的 smoke 只能作为诊断证据。

## 修改前检查表

1. 写下 owner、可变状态、失败/重试决定者和最终资源责任；若答不出，先回到 ADR。
2. 区分 immutable contract、冻结语义、per-attempt resource 和 process-local runtime，避免把
   runtime object 放入 plan 或 contract。
3. 仅从 Server 的显式组合路径取得生产依赖；不添加 fallback、global registry 或 all-in-one
   shortcut。
4. 对外部效果后的观察建立新的 scope；对 attempt replacement 禁止 semantic re-planning。
5. 为变更选择最小的 focused check，并在产品主张上补 `1FE+3BE` 证据；单独记录环境
   阻塞和未达成的性能 gate。

## 取回历史改名工具

仅在处理跨越 #1519 的旧分支时使用。先保存分支改动和新增文件，记录原提交。在待迁移仓库根把冻结版本取到树外独占空目录。

```bash
cpa7b_commit=9b31935b85eb74cc804038798fff1494e847cef6
replay_dir="$(mktemp -d)"
git archive "$cpa7b_commit" tools/cpa-7b | tar -x -C "$replay_dir"
git ls-tree -r --name-only "$cpa7b_commit" tools/cpa-7b
find "$replay_dir/tools/cpa-7b" -type f
```

核对两份清单后，按归档内 `README.md` 的基线和预览步骤操作。已经改名的树跳过应用。该工具只处理当时的改名，不能用来切换 WorkerService。
