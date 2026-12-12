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


# NovaRocks - AI Agents Guide

This document is a quick operational index for agents working on NovaRocks.
It is designed to help you quickly:
- locate the right code paths
- understand the current execution architecture
- implement changes without semantic drift

This guide focuses on high-frequency implementation details and modification entry points.

---

## 1. Project Overview

NovaRocks is a **Rust-based, cloud-native, compute-storage decoupling friendly**
analytical query engine.

Its production runtime is the NovaRocks FE/BE role model:

- **FE/BE roles**
  - `coordinator` owns the Trino HTTP SQL entrypoint, statement admission, planning, and
    distributed coordination.
  - `worker` owns local fragment execution and the gRPC boundary.
  - `all-in-one` is a server-owned local supervisor that reads one normal FE
    config and one normal BE config. It preserves the FE/BE application
    boundary and is not an application role or separate production topology.

- **Role-local catalog deployment**
  Each role prepares its own Trino catalog properties and NovaRocks
  extensions before starting services. The FE places each fragment against
  verified catalog manifests from live BEs. The BE resolves its Task catalog
  subset against the exact local definitions before Provider I/O. Each role
  owns its own REST and storage credentials. The FE memory catalog store is
  available only in development builds. See
  [ADR-0292](docs/adr/ADR-0292-install-catalogs-and-credentials-per-native-role.md).

- **Sealed external Connector providers**
  - Server sealed manifest 保留 Iceberg 与 Paimon 注册；Iceberg 保持既有读写能力。
  - Paimon 读取已暂停：catalog 配置与投影保留，目录和读取操作明确返回 Unsupported，
    不进入 pure catalogue。恢复须待 paimon-rust 及其依赖支持 Arrow 60 与 zstd 0.14，
    并重新满足 ADR-0138 的授权读取边界；见 ADR-0204。
  - StarRocks is retired: its source remains for reference, but it has no active
    read capability and `[connector.starrocks]` is rejected at configuration
    parsing.

Columnar processing is centered on Arrow `RecordBatch` / `Chunk`.

---

## 2. Architecture Overview (Current Code)

### 2.1 FE/BE Roles

```text
SQL client
  `- Trino HTTP protocol ------> NovaRocks coordinator
                                      |
                                      v
                            Frontend SQL / logical execution
                                      |
                                      v
                            gRPC fragment submission
                                      |
                                      v
                            NovaRocks worker
                                      |
                            Pipeline / Runtime / Connectors
```

---

## 3. Non-Negotiable Rules (High Priority)

1. **Strictly follow frozen contracts and type metadata**
   No fallback behavior, no guessed defaults, no implicit type downgrade.

2. **Fail fast on unsupported or ambiguous semantics**
   Return explicit errors in parsing/lowering stages instead of "best effort" execution.

3. **Keep protocol and execution responsibilities separated**
   gRPC is the FE/BE process boundary; execution semantics belong to
   their Rust application owners.

4. **Keep role and Connector responsibilities explicit**
   FE owns SQL admission and global coordination; BE owns local execution.
   Connectors own external-system facts. Do not mix those owners through
   process-global state, direct calls, or transport fallback.

5. **Distributed deployment is the source of truth; all-in-one is test-only**
   The real, user-facing deployment is NovaRocks distributed (1 NovaRocks FE +
   N BE; CI baseline 1FE+3BE). The single-process all-in-one form is only a
   testing convenience. It starts normal FE and BE role runners with a pair of
   deployable configs. Do NOT model for, or add special-case branches for, the
   single-process form. Cluster-topology quantities (broadcast fanout,
   backend count, per-node budgets) must be read dynamically from the live BE
   registry, never hardcoded or defaulted to "single-process = 1 node". Tests
   must never pass only in standalone while failing under 1FE+3BE.

6. **External orchestration owns backend desired membership**
   In `coordinator`, `ClusterBackendService` owns a rebuildable in-memory address
   registry. Workers announce their Control address via authenticated
   `discovery.uri` HTTP requests. The coordinator pulls exact process and
   catalog facts before granting placement. The registry is keyed by Control
   address and expires 30 seconds after the last accepted announcement.
   RPC listeners belong to workers. StateStore never supplies membership.
   Core reads the topology through `BackendTopologyPort`. Announcement
   expiry and heartbeat loss affect future admission. Existing attempts
   retain original lifecycle, control, transport and confirmed replacement
   evidence. See [ADR-0310](docs/adr/ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md).

7. **Language policy**
   - User interaction and design docs: Chinese
   - Code comments, logs, error messages, commit messages: English

8. **执行与句柄词汇**
   进程间调用采用 RPC，逻辑执行与 BE 交互的事实和效果采用 Backend，见
   [ADR-0297](docs/adr/ADR-0297-name-engine-concepts-by-responsibility.md)。
   遵循 [ADR-0216](docs/adr/ADR-0216-execution-vocabulary-participation-task-and-handles.md)：
   Participation 指协议参与，QueryContext 只指查询资源上下文；Task 只指协议 task，
   plan fragment 与 commit fragment 保留。execution、worker、control-runtime 中的 driver
   只指 pipeline driver，调度单元为 DriverRunner。Lease 只用于限时、可续约的授予；
   Role 不用于义务；Handle 只用于惰性引用。两类必须消费的义务均以 Obligation 结尾，
   没有 Drop 的类型也不例外，文档须说明是否受检。测试消费的日志标记须先在
   `novarocks/failpoint/src/observation_marker.rs` 注册，生产方与 Rust 消费方共用常量。

9. **对齐业界的平衡点，不做比业界更严的设计**
   NovaRocks 目前处在追赶者位置：首选 Trino、Databend、RisingWave 等成熟系统经过生产验证的方案（本地参照见第 10 节），
   拿不准哪种做法适合时提出来讨论，不自行发明。不做比它们更严、更精细的设计：更强的保证、更精确的统计、更细的跟踪
   与退出证明、更严的校验或限制，原理上可能是对的，但实现、性能和演进的成本通常不值得，成熟系统会停在合理的平衡点。
   例如按每次分配精确归属并授权内存，或要求每个后台 I/O 证明退出后 Task 才能完成；同类系统接受近似的内存统计，
   取消时直接丢弃后台读。只有说得清明确收益（产品要求、经测量的问题、真实故障）时，才把更严的方案连同成本和业界
   做法提出来，由用户裁决；既有 ADR、类型或总纲中的更严立场不是保留理由。每个硬上限、配额和参数取值范围都要有
   依据（协议或格式、真实实现边界、测量、业界共识），“更安全”“更有界”不算依据，路径上已有的限制同样复核。
   本条不放宽第 1、2 条：结果、类型元数据和失败语义仍须准确。判断方法见 workbench
   `workflow-contract.md` §2.2。

---

## 4. Key Code Index (Validated Against Current Repository)

### 4.1 Entrypoints and Services

- `novarocks-server/src/main.rs`
  Top-level command dispatch. The installed `bin/launcher` and `bin/novarocks` share one dispatcher.
  `run` and `start` prepare the role selected by the directory before startup side effects.
  The `all-in-one` test command prepares a pair of directories.
  Server application composition and role runners live in
  `novarocks-server/library/src/**` (`novarocks-server-application`); the root
  `novarocks-server` package owns the thin CLI; the application library owns
  process allocator installation.

- `novarocks/server/coordinator/src/**`
  FE application composition、SQL admission、catalog projection、RPC adapter 与领域 publication。
  `novarocks/coordination/logical-execution/src/**` 拥有纯逻辑执行政策：授权、恢复、可见性、
  计算就绪与结论；`novarocks/coordination/attempt/src/**` 拥有纯 attempt 协议决定。
  `novarocks/query/statements/src/coordination/executor/**` 执行已决定的动作并回报原事实，
  `runtime_registry.rs` 保原注册、health 与实际退出；supervisor 只在原准备后安装，不保留安装后驱动循环。
  FA 的 `control_runtime/logical/**` 与 `task_execution/host/**` 保同原预付端口、I/O、回执、
  工作报告与受控析构，不能代做恢复或领域完整性决定。两个核心按显式时间、种子和被动输入运行，
  不持 Session 或资源 owner。见 [ADR-0237](docs/adr/ADR-0237-pure-logical-execution-and-original-host-custody.md)。
  Long-lived Catalog
  generation ownership remains in `novarocks/catalog/service/src/**`.
  `state_family/**` is the closed manifest of every frontend-local state
  family: it owns each family's classification (`ExternalProjection` /
  `ProcessRuntime` / `Accelerator`) and is the single definition point for
  persistent key prefixes and record versions, so a runtime family
  structurally cannot own durable state (ADR-0114).

- `novarocks/worker/src/**` and `novarocks/native-adapter/src/**`
  Worker owns BE-local Task/Participation admission, lifecycle, leases, convergence
  and connector execution policy. The RPC adapter owns generated stubs/codec,
  listener composition, data-plane handlers and role-local wire projection.
  Keep generated DTO decode at the adapter boundary; do not move it into
  Worker or recreate a Backend facade.

- `novarocks/execution/kernel/src/**` and `novarocks/execution/types/src/**`
  Carrier-neutral execution, query lifecycle contracts, and runtime
  kernels shared by FE and BE application owners. `execution-types` owns the
  identities and contracts both roles must agree on; `execution` owns the
  runtime that runs under them.

- `novarocks/coordination/types/src/**`
  仅共享 FE owner 之间的准确身份、时间、最终端口消息与被动失败事实；无 Tokio、领域载荷、
  Session、closure、资源 owner 或恢复算法。唯一逻辑恢复政策在 `logical-execution`，
  Query Application 负责原身份/准备与监督执行器，FA 的宿主持原载体和真实退出；writer/统计
  完成证明仍属 Frontend 领域。共用 `control-runtime` 只核来源、原 Work/票据、失败保管与退休，
  不识别 FE 负面业务内容；失败清理时刻由宿主一次冻结，已有远端期限只缩短。
  见 [ADR-0198](docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) 与
  [ADR-0237](docs/adr/ADR-0237-pure-logical-execution-and-original-host-custody.md)；源码结构与局部测试不证明整族分布式或最终全工作区验证完成。

### 4.2 SQL Frontend: Parse, Plan, Admit

- `novarocks/sql/planner/src/system_table.rs` 与 `novarocks/query/statements/src/system_tables/**`
  系统表纯声明、catalog 绑定、注册表、请求与类型化批快照契约。SQL 先完成名称/声明补全，
  再按所需列与保守键约束请求快照；普通 EXPLAIN 不获取快照。注册表不保管某句的 pin、IO 或 CPU。
  `system` 与各 catalog 的 `information_schema` 保持只读，见 ADR-0226。

- `novarocks/sql/parser/src/**`
  拥有 NovaRocks 唯一的 Trino SQL 词法、文法、带位置 AST 和 printer。
  生产语法采用 Trino 文法。AST、printer 与能力准入的分工见
  [ADR-0261](docs/adr/ADR-0261-trino-sql-without-syntax-extensions.md)。

- `novarocks/sql/planner/src/{analysis,analyzer,semantic}/**`
  Name and expression resolution, type rules and semantic validation.
  关系取得别名后，该别名是该关系在当前查询层的唯一限定名。
  SQL 分析器以类型化错误报告未支持的查询构造。

- `novarocks/sql/planner/src/optimizer/**`
  Logical/physical optimization: `rewrite/rules/**` and `cascades_rules/**` for
  rules, `cost.rs` and `estimate/**` for cost and statistics, `options.rs` for
  session-level rule disabling.

- `novarocks/sql/planner/src/planner/**`
  Builds logical plans, materializes optimizer output into planner physical IR,
  and plans distributed fragment topology (`logical/`, `physical/`,
  `distributed/`, `pipeline/`, `runtime_filter/`).

- `novarocks/query/statements/src/sql.rs`, `novarocks/query/statements/src/sql/**`
  `sql/trino_admission.rs::admit_trino_statement` 准入 Trino 语句 AST 并把类型化 DDL/DML 交给对应作者。
  文法错误返回 `SYNTAX_ERROR`，已解析但未支持的能力由对应消费层返回 `NOT_SUPPORTED`。

- `novarocks/server/coordinator/src/query_execution/dml/**`
  DML flows — `insert.rs`, `delete/**`, `mutation.rs` / `mutation_flow.rs`,
  `truncate.rs`, `add_files.rs`, `ctas.rs` / `iceberg_ctas.rs`,
  `iceberg_writer.rs` (INSERT INTO).
  主分支 DELETE 由 `delete/absorption.rs::select_delete_path` 复用原读观察和 Provider 吸收证明，
  在原 Root 选择空结果、元数据提交或行级执行。`query/delete_action/choice.rs` 仅在行级分支等待 BE。
  `query/delete_action/metadata_commit.rs` 沿原数据变更会话消费实际发布快照的计数并核对一次未知结果。
  见 [ADR-0260](docs/adr/ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md)。

- `novarocks/server/coordinator/src/query/{statement_action,read_action,write_action,mutation_action,ctas_action}.rs`
  当前 governed 语句接缝：普通 Read 保留 Client 窗口与流式 handle；Internal 写入由稳定 Action
  编排 prepare、计算、publication 和必要 finalize。共享阶段/计算在 `query/statement_computation.rs`，
  共享 publication 在 `query/statement_publication.rs`。计算就绪、必要业务就绪与真实退出分别取证；
  成功和失败路径保留累计外部效果，seal/NoOp 不冒充最终 CREATE 或真实提交。
  命令完成经 Query Application 的 `StatementCommandCompletion` / `GovernedCompletionStatementResult`
  保留原领域的 Counted/NoCount；Query Application 从原 AST 冻结静态完成形状，Trino 只投影
  `columns`、`data`、`updateType` 与 `updateCount`。普通/MOR 取同 Session 完整冻结的 Root
  计数，CTAS 等取最终 CREATE；无真实计数时为 NULL，不能填零。
  计数数据页之后仍须请求终页确认；完成数据不替代原 visibility、取消与实际退出。见 ADR-0217。
  Iceberg 的根记录由 `novarocks/server/coordinator/src/query_execution/write_result.rs` 组装，
  `novarocks/server/coordinator/src/query_execution/write_session/computation.rs` 在原 CPU 范围内逐记录
  解码并交给 Provider。完整写集仍须通过根 EOF、参与方成功与取消/期限检查才交给原发布方。
  Provider 持有计量的紧凑条目并在原 operation 中滚动写出 manifest。CTAS 的有界回执与进程内附件
  一起交给原建表发布，附件保留紧凑条目和准确计数。见
  [ADR-0262](docs/adr/ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md)。

- `novarocks/server/coordinator/src/statistics/{application,attempt_executor,service,read,publication}.rs`
  ANALYZE 在原语句的 Internal Root、冻结会话设置与 query permit 下完成 capture、计算与发布，
  首次 capture 的完整 binding 原样交给 attempt；没有后台 job、串行 worker 或 permit 移交。
  计算沿共享 `statement_computation.rs`，Ready 在 payload 移交前保留原 statement retention；
  publication 与 residual 继续保管同原 Session，空表无统计产物时不发布 Puffin。
  scoped CPU 作者在 `query_execution/internal_result_cpu/scoped_statistics.rs`，准备访问保管在
  `query_execution/statistics/preparation.rs`。普通业务拒绝、actual quiescence 与 raw health 分别保留，
  不能用其中一项代替另一项；这些源码入口不证明整族或分布式验收完成。

- `novarocks/resource/workload-control/src/result_window.rs` 与
  `novarocks/resource/workload-control/src/result_window/retained_bytes.rs`、
  `novarocks/query/statements/src/cpu.rs` 与
  `novarocks/query/statements/src/cpu/bounded_worker.rs`、
  `novarocks/server/coordinator/src/rpc/transport_capacity.rs`
  分别拥有结果数据预算、实际 worker/队列和 FE 控制账本的传输 bytes/items 布局。
  传输按进程和准确 BackendProcessId 计量，WC 继续提供原联合准入及载荷保管。scope、完整 D 与
  factory 身份不能自行授予资源；普通 Full 沿原队列可取消等待，不当作资源失败。
  出队归还队列位置，已开始工作及结果析构仍按实际退出归还原运行资源。
  Client 复用原结果窗口，Internal 计算位置与保留数据分开，不与 worker 数绑定。
  复制前按实际 buffer 的 old+new 并存峰取得同一预算回执，最后实际 alias 退出才退款；
  额外 schema lifetime 不授予 byte author。same Root 自持数据导致预算不足时 typed 拒绝，
  不等待自己、不建立递归 SDK invoice。当前实现沿上述 owner 接线；分布式与最终全工作区的验证范围、
  失败处置与验收资格分别核对。

- `novarocks/server/coordinator/src/query/{mv_action,mv_read_action}.rs` 与
  `novarocks/server/coordinator/src/mv/service.rs`
  MV 的 CREATE、DROP、普通 ALTER、Refresh/Repartition 与 EXPLAIN 分别走原 Root 的
  控制、数据或只读 Action。FE 组装 `MvKeyedProductService`、readiness 与 Provider activation。
  `novarocks/maintenance/mv/src/service.rs` 的 `MvProductOperations` 保业务闸门，
  `novarocks/maintenance/mv/src/process_runtime.rs` 管理本进程的目标就绪与发布归属。
  已验证范围、既有失败、能力限制与正式准入资格分别核对。

- `novarocks/scalar/types/src/canonical_fact.rs` 提供版本化事实的规范编码；
  `novarocks/connector/types/src/source_type.rs` 保留 Provider 的结构化源类型。
  `novarocks/server/coordinator/src/mv/domain/persistence/source_bindings.rs` 汇合原语句的
  SQL occurrence、视图依赖和 Provider 观察；Iceberg 在 `storage_inspector/storage_mapping.rs`
  沿实际读写作者签发目标映射。 `novarocks/maintenance/mv/src/persistence/keyed_documents.rs`
  核对 B 对 D/L/M 的完整引用，历史 P 使用自己的 B 解码源水位。见
  [ADR-0267](docs/adr/ADR-0267-mv-publishes-bound-source-and-storage-facts.md)。

- `novarocks/maintenance/mv/src/persistence/{resolution.rs,keyed_documents.rs}` 从 S 的当前快照记录、
  表属性标记与 Provider 的初始发布事实解析适用的 P。改写、刷新和 EXPLAIN 读取同一资格。
  `novarocks/server/coordinator/src/mv/domain/refresh/{strategy.rs,decision.rs,recovery.rs}`
  分别拥有策略、完整覆盖与删除核验决定、按 Pending 指向的旧 P/B 和冻结预算进行的严格恢复。
  Iceberg 的 `commit/mv_dispatch.rs` 及 `commit/retirement.rs` 核对当轮标记键、固定 main 与退役载体。
  状态观察、外部效果结论和原清理各自取证。见
  [ADR-0278](docs/adr/ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md)。

- `novarocks/maintenance/mv/src/aggregate_refresh.rs`、
  `novarocks/server/coordinator/src/query/mv_action/step/{aggregate,aggregate_prefix}.rs` 与
  `novarocks/connector/iceberg/src/document_storage/keyed/aggregate_state.rs` 分别拥有聚合 MV 的
  接续决定、原语句内私有 T 写入与前段核验、以及 Provider 对 T 的准确快照证据。可见 S 的
  发布只消费原请求确证的 T 快照。前段核验的 P/B、S/T 身份及窗口随同一 Root 保留。
  见 [ADR-0290](docs/adr/ADR-0290-aggregate-mv-state-precedes-result-publication.md)。

- `novarocks/server/coordinator/src/catalog_application/statement.rs`
  Catalog, database and table DDL against the projected catalog.

- `novarocks/query/trino-http/src/**`
  Trino HTTP：`server.rs` 组合监听与 drain，`driver.rs` 投影原语句结果，
  `registry.rs` 保管不可变页、重放与结算，`body.rs` 保管实际响应写出，
  `error_mapping.rs` 编码 typed 错误。根结果只使用显式 TrinoJson 呈现事实；Internal
  Scalar/CountOnly/Arrow IPC 保留原领域。见 ADR-0203、ADR-0217。

### 4.3 Compiled Package and BE Preparation

- `novarocks-server/library/src/{static_plan.rs,compiled_composition.rs}`
  Server 唯一组合 compiled package 解释器；FE/BE 共用冻结的 pure 目录与 codec 上限。
  `command.rs` 的 `--build-info` 输出 pure 摘要、封存定义数及确定排序的排除清单。
  没有解释器选择 CLI、candidate feature 或 v1 fallback。

- `novarocks/server/coordinator/src/query_execution/physical_encoding.rs`
  从完成的 planner physical IR 经 `encode_completed_packages` 冻结 package。
  SQL 的精确结果声明、类型与函数准入快照必须随原始输入保留，不能从展示信息猜测。

- `novarocks/scalar/expression-types/src/{unit,builder}.rs`
  `BoundExprSet` 已冻结有序端口、局部定义、根、控制流、调用声明与静态请求；
  codec 用受检的中立 parts 构造单元。物理计划包在 PhysicalNode 信封承载单元，
  类型、常量和函数绑定由 package 共享。节点字段的根与端口由 `novarocks/execution/physical-plan/src/node_roots.rs` 核对。
  见 [ADR-0238](docs/adr/ADR-0238-self-contained-expression-units-and-explicit-environments.md)。

- `novarocks/execution/plan-codec/src/physical_package_v2/**`
  package 编解码与验证；`frozen_limits.rs` 拥有生产编码/解码上限和常量策略。
  `physical_type_v2.rs` 与 `physical_expression_v2.rs` 拥有对应 frozen vocabulary。

- `idl/novarocks/{service.proto,execution_shared.proto,physical_package_v2.proto}`
  `FrozenFragment` 仅携带 opaque package；旧计划树字段永久 reserved。
  `execution_shared.proto` 保留 RF 与类型共享消息的 `novarocks.plan` namespace；
  Rust `plan` 模块仍存在不代表存在 v1 decoder。

- `novarocks/rpc/codec/src/{creation.rs,resource_preflight.rs}` 与
  `novarocks/native-adapter/src/{task_protocol.rs,static_package_admission.rs}`
  在 Task 接管之前约束载体资源，准确保留 replay/identity 与 Worker 的 charge 所有权。
  接管后的 package 语义解码和局部编译仍由 BE preparation 执行。

- `novarocks/native-adapter/src/backend_task_execution/{compiled_package.rs,execution_host.rs}`
  解码 package、验证 provider recipes，经 LocalCompiler 产生 `LocalProgram`；
  再绑定本 Task 的 scan、writer、exchange、sink 与 RF endpoints，准备 compiled pipeline。
  `compiled_scan_binding.rs`、`compiled_writer_binding.rs` 和 `compiled_runtime_filter.rs`
  分别承接这些角色本地投影；`type_decode.rs` 是 RF 等消费者共用的类型解码 owner。

生产静态计划只有 package → LocalCompiler → compiled pipeline 一条路径。generated DTO
投影留在 adapter，纯降级留在 LocalCompiler，Task 生命周期留在 Worker。
修改前阅读 [ADR-0185](docs/adr/ADR-0185-compiled-packages-are-the-sole-static-plan-path.md)。

F0–F2 只交付翻转、删旧与完整 R/D/U 失败交接，不代表能力补齐或 CI 全绿。只有准确具名的
能力拒绝可临时登记，错误结果、崩溃、非预期超时与未覆盖项不能白名单化。整个 UEA-5E 的 Z
仍须清零修复账、相关登记及 pure 排除清单，并完成1FE+3BE 与全部约定 CI 的最终验证。

### 4.4 Local Program and Operators

- `novarocks/execution/physical-plan/src/system_relation.rs`、
  `novarocks/execution/plan-codec/src/physical_package_v2/system_relation.rs`、
  `novarocks/execution/local-compiler/src/system_relation.rs` 与
  `novarocks/execution/kernel/src/exec/pipeline/builder/compiled_system_relation.rs`
  拥有独立系统关系的批序列、编解码、降级与 BE 游标源；每次消费批次，不整份拼接，
  不登记为 SQL 常量或借用 `StaticValues`。类型、几何和实际存储责任仍由原作者核对，见 ADR-0226/0227。

- `novarocks/scalar/expression-types/src/**` 与 `novarocks/scalar/expression/src/**`
  前者拥有中立单元构造、封存和校验。后者从显式环境、完整输入布局和安装函数目录纯编译
  `CompiledExprSet`，并在 `novarocks/scalar/expression/src/evaluator.rs` 及 `evaluator/**` 求值，
  依赖闭包止于 Functions、中立契约和 Arrow。`evaluator_view.rs` 为关系算子与本地程序提供编译单元的只读视图。
  求值器撰写叶子调用协议，宿主提供原控制、分配、准入和来源存储，见
  [ADR-0239](docs/adr/ADR-0239-expression-evaluation-and-host-admission.md)。

- `novarocks/scalar/functions/src/authoring.rs`、`signature.rs` 和 `overload_selection.rs`
  提供标量函数的登记、签名语言和 Trino 重载选择。族作者提供类型化行体或整批工厂，
  `novarocks/scalar/builtin-functions/src/lib.rs` 按函数包顺序组合 builtin。
  Server 继续封存实际受检安装。共享值语义和族实现的归属见
  [ADR-0321](docs/adr/ADR-0321-author-scalar-functions-through-one-registration.md)。

- `novarocks/scalar/expression/src/typing.rs` 拥有节点级定型、转换和原重载定稿。
  `novarocks/sql/parser/src/syntax_call.rs` 投影特殊语法的原实参，SQL 使用原语句准入并发射已定型转换。
  `rebind_unpublished_nullability` 沿实际端口保留来源、控制与同一重载。开发文本入口在
  `novarocks/scalar/expression/src/testkit/expression_text.rs`，与 SQL 共用迁移判定并核对实际环境。
  见 [ADR-0245](docs/adr/ADR-0245-scalar-typing-finalizes-the-original-overload.md)。
  CAST/TRY_CAST 的转换语境和 TRY 的错误作用域见 [ADR-0252](docs/adr/ADR-0252-trino-casts-and-row-error-scopes.md)。

- `novarocks/scalar/types/src/operator_function.rs` 冻结已迁入运算符的函数身份，Functions 保管隐藏定义、
  准确重载效应与整批 kernel。SQL 的 `common/negation.rs` 按身份读实参并保持渲染边界。
  取负沿普通调用参与折叠，错误行保留原式。迁移规则见 [ADR-0244](docs/adr/ADR-0244-operators-are-identified-catalogue-functions.md)，
  遗留面见 [表达式层遗留面](docs/guides/development/expression-layer-legacy.md)。

- `novarocks/execution/local-compiler/src/**`
  只消费已冻结的 package、pure function/provider facts，产生纯 `LocalProgram`；
  不获取 Task、connector runtime 或 topology。能力拒绝必须与非法输入及控制失败保持 typed 区分。

- `novarocks/execution/local-program/src/**`
  纯 Task-independent 节点、compiled expression、layout、sink 和 binding requirement facts；
  不拥有 live scan、writer、connector 或 async capability。

- `novarocks/execution/kernel/src/exec/node/**`
  compiled 复用的中立值描述、scan/writer 等运行能力；不构造旧执行树。
  不得按目录名删除共享值类型、typed failure 或实际 construction helper。

- `novarocks/sql/planner/src/optimizer/rewrite/rules/fold_constant.rs` 与 `fold_constant/{evaluation,admission}.rs`
  在 `LogicalNormalize` 逐节点折叠。候选节点与常量子节点经 `planner/optimizer_bridge/scalar.rs` 物化后，
  复用 `planner/distributed/build/contract_lowering/standalone_scalar.rs` 的零端口单根降级，
  由 `compile_expr_set_pure` 编译并在一行零列批次上求值。结果按原 arena 类型准入，缓存与
  `ScalarArena` 同寿命。折叠宿主沿原编译控制检查点，必需常量仍在 FE 原语句资源作用域求值。
  `novarocks/scalar/expression/src/call_authorship/**` 撰写标量调用控制形状、声明与效应摘要；
  SQL 核对原绑定、请求与来源日志，密封 Functions 目录随编译请求进入 SQL。
  见 [ADR-0242](docs/adr/ADR-0242-constant-folding-compiles-expression-units.md)。

- `novarocks/execution/kernel/src/exec/operators/compiled_expression.rs` 与 `novarocks/execution/kernel/src/runtime/scalar_memory.rs`
  Execution 在此绑定输入、控制、原来源和失败投影。标量调用体、SQL/JSON 临时结构和 BE 准备期
  的普通分配沿原 Task 内存作用域归属。原安全点比较已计与线程增量，交付本次尝试的越限首因。`novarocks/execution/kernel/src/exec/expr/**` 承接存量测试与 fixture。
  原 admitted CV 与 canonical runtime 参数分开保留。
  同形常量规范化保留原 pool/ordinal 与实际 creator；source custody 按真实 Arrow 子树的
  geometry/validity 预检并续接。根无 Buffer 不代表后代无 Buffer；来源持有不授予容量。
  控制结果的 carrier 准入、精确宽度/NULL 与布局预检共用 Functions `control_values.rs` 和
  `selected_copy` 作者；`FixedSizeBinary` 保持原宽度字节，不重解释成整数或变长 Binary。
  IN 借用比较与候选归约由 `novarocks/scalar/functions/src/inlist.rs` 保管。普通调用沿已选
  位置规则消费实参，Boolean 的 Value/TruthOnly 和 Let 沿同一守护使用点。见
  [ADR-0281](docs/adr/ADR-0281-argument-demand-preserves-sql-errors.md)。不得用函数名重建调用。

- Iceberg UPDATE 与所有 MERGE 形状在原 v3/类型/ref 准入后只走 MOR，legacy write-mode
  属性不选算法。Provider 同一作者签发规范输入 W 与可选完整存储 T；仅对应 T 的 plain
  physical Fixed 叶允许 W Binary，W 保留 T 各层 required 和其余完整事实，不能从 carrier
  或原 Field 注释猜 nominal。SQL 的原 value-conversion 作者在完整 source query 外层完成
  普通 S→V，V 保留 source NULL 与获准 Fixed(m)；普通 CAST/MAP/ROW 能力不扩大。
  原 event/writer assignment 在实际选行后以 CheckedWriteInputProjection 保留 V/W/T，
  Execution 在 Provider I/O 前将可达嵌套 required NULL 作为 Data 拒绝，再由原 scoped hydrate
  构造 W；父 NULL/偏移不可达槽不误拒绝。Provider 按 T 检查可达非 NULL 原 bytes 的定长
  宽度，坏宽度为 typed Data，required NULL 兜底仍 Internal；控制/契约错误保留原分类。
  V 与 W 保留独立 projected ValueId，统计消费实际 W。设计接受不代表最终验证完成。
  见 [ADR-0233](docs/adr/ADR-0233-iceberg-mor-only-and-provider-owned-write-validation.md)。

- `novarocks/execution/kernel/src/runtime/function_set.rs`
  只封存真实 EngineFunctionCatalog metadata；不持有旧实现 map、legacy registry 或 implementation manifest。
  安装事实及计划修订沿各自的作者与校验路径保留。FE 放置比较薄 CLI 发布版本的完整文本，
  版本相符的 BE 仍须通过原认证、进程与 catalog 条件。详见
  [ADR-0295](docs/adr/ADR-0295-admit-native-backends-by-release-version.md)。

- `novarocks/execution/kernel/src/exec/operators/**`
  compiled 算子与 factory；`compiled_expression.rs` 直接运行 compiled expression，
  不经旧 arena 或名字分派。

- `novarocks/execution/kernel/src/exec/chunk/{mod.rs,chunk_impl.rs}`
  `Chunk`（Arrow `RecordBatch` 包装）及 slot metadata mapping。

### 4.5 Pipeline Execution Framework

- `novarocks/execution/kernel/src/exec/operators/data_stream_sink/output_groups.rs` 与
  `novarocks/execution/kernel/src/exec/chunk/output_batch.rs`
  分别拥有准确流的发送组和收发共用的批构建器。LocalCompiler 冻结的顺序要求选择共享组或 driver 私有组。
  Task 行、字节政策与 BE 的 `driver.max-page-partitioning-buffer-size` 决定目的批。
  原边允许且发送留存可开始时在组锁外编码，广播沿各流信用共用一份编码。
  见 [ADR-0319](docs/adr/ADR-0319-share-partitioned-output-batches.md)。

- `novarocks/execution/kernel/src/runtime/node_memory.rs` 和
  `novarocks/execution/kernel/src/exec/pipeline/driver_step/funding.rs` 保管原 Task 的预付等待。
  原申请在步界退出内存作用域，订阅同一节点池的余额下降后再试。算子仍持有自己的输入、续算与授权。
  driver 每轮绑定一次原 Task。步界先读本次尝试的首因槽，再按需要比较 Query 已计与本线程增量。
  处于发布中时结束本轮并保持就绪。真实源退出与已有输入、范围、EOF 的排空继续沿原调度协议完成。
  `novarocks/execution/kernel/src/exec/pipeline/memory_wait.rs` 是停放和排空的验证入口。
  S1 的池容量只约束预付，普通分配按原 Task 归属并检查冻结的查询上限。
  见 [ADR-0318](docs/adr/ADR-0318-account-worker-memory-by-trino-query-hierarchy.md) 与
  [ADR-0313](docs/adr/ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)。

- `novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs`
  从 `LocalProgram` 和本 Task 准确绑定的能力建立 pipeline；`builder.rs` 拥有共享图值。
  `binding.rs` 定义 `ExchangeBindings`、`ScanBindings`，writer bindings 在 `runtime/task`。

- `novarocks/execution/kernel/src/exec/shared_stage/**` 提供共享阶段件，`novarocks/execution/kernel/src/exec/operators/setop/staged/**` 拥有 DISTINCT 集合运算的构建、探测与导出。见 [ADR-0243](docs/adr/ADR-0243-set-operation-shared-stages-and-exactly-once-placement.md)。

- `novarocks/execution/kernel/src/exec/pipeline/executor.rs`
  生产入口 `prepare_compiled_program_with_sink_materializer` 先建立计算图，再按实际 root DOP
  绑定 sink。change-stream 的独立 summary pipeline 加入同一 DriverBatch/DriverGroupCompletion，
  不等待 Task terminal，也不从请求 profile 猜贡献者数量。program 与 Task 能力分别传入，
  不能重建已删除的 construction plan bridge。

- `novarocks/execution/kernel/src/runtime/task/sink.rs`、`exec/pipeline/builder/compiled_writer.rs`
  Router 按原 static branch 绑定 provider route；fragment 级 summary 声明独立保留种类、作者与分支。
  全局分支顺序为原 sink 分支后接声明的 summary；表达式 root 保留原 branch 身份。
  作者在 driver 创建前冻结贡献单位，末尾 Source 创建核对全部单位已领取；各 summary pipeline
  加入同一 DriverBatch。Router 出具 WriteCounts，ContentApply 节点出具 DeleteVerification。
  writer 以相同 canonical typed key 分别消费 InstanceV1 与 DriverV1 hash 域；条件断言仅对
  WhenTrue 行判重，FALSE/NULL 绕过 key。逻辑 finish 以 Source 公平消费有界 writer-results、
  各种类准确 source-bound summary 和原核心续体，不为同一 summary receiver 构建第二个 Source。
  核心契约见 [ADR-0208](docs/adr/ADR-0208-logical-write-counts-and-strict-stream-delivery.md)，
  冻结放置与装配见 [ADR-0206](docs/adr/ADR-0206-frozen-write-placement-and-task-completion-assembly.md)，
  类型化种类、作者单位与逐种类完成见 [ADR-0222](docs/adr/ADR-0222-typed-task-summaries-and-per-kind-completion.md)，
  内容应用节点作者见 [ADR-0278](docs/adr/ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md)。

- `novarocks/execution/physical-plan/src/validation/content_apply.rs`、
  `novarocks/execution/kernel/src/exec/pipeline/builder/compiled_content_apply.rs` 与
  `novarocks/execution/kernel/src/exec/operators/content_apply/**`
  分别核对 ContentApply 的准确内容端口、同路由、节点作者，以及本地 capture、finalize、probe、tail。
  内容与权重按完整输入归并，匹配 S 的可见副本后经原数据输出进入 writer，核验另走 summary。
  `novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs` 核对白名单并冻结维护输入的 MustDrain，
  `novarocks/connector/api/src/connector/read_stack/split_source.rs` 保留原自然末批与按依据归属的裁剪。全量、
  首刷及增量的数据计划共用覆盖合同。当前候选的全域验收见对应执行证据。

- `novarocks/execution/kernel/src/exec/operators/{write_layout_key,write_spread}.rs`
  分区亲和边的发送算子向已绑定 Provider 求分区键，Execution 按目的 Task 与发送端实际 DOP 扩散热点。
  `routing_only` 键穿过 `HierarchicalV1` 的实例级及 driver 级 hash，接收端在本地交换后将它剥离。
  `ByKey` 的输入和归属契约仍由原作者校验。writer 队列的空位准入、软占用阈值与真实 tracker
  见 `exec/pipeline/async_writer.rs`，TableWriter multiplex 的单行分帧另行生效。
  见 [ADR-0235](docs/adr/ADR-0235-iceberg-write-layout-and-data-plane-capacity.md)。

- `novarocks/execution/kernel/src/exec/pipeline/driver.rs`
  Driver execution logic.

- `novarocks/execution/kernel/src/exec/pipeline/global_driver_executor.rs`
  Global driver scheduling executor.

- `novarocks/control-runtime/src/{exit_work.rs,exit_custody.rs}` 与
  `novarocks/worker/src/control_runtime/participation_host/work_issuer.rs`
  保管原 `ExitObligation`、panic 与 `ExitCustody`；`run_future` / `run_blocking`
  先销毁本工作和 captures 再报告退出，由原看管方消费报告、退休并回收 header。
  `ParticipationInstanceGrant` 与 `InstanceWorkIssuer` 只从原参与派生实例和 RF sender 工作。
  凭证放在负责 join 的 owner，不能以 abort、terminal 或超时替代实际退出；
  第三方内部阻塞副作业与显式服务移交边界见
  [ADR-0218](docs/adr/ADR-0218-work-credentials-and-credentialed-entries.md)。

- `novarocks/worker/src/host.rs` 的 `TaskPreparationContext`、`TaskScanSourceIssuer`
  与 `PreparationControlLoan` 按 Worker 原 Task 记录签发控制令牌及 scan 根/范围；
  `AdmissionProof` 仅证明签发时存活，不授予容量、派生权或未来生命周期保证。
  Execution 与 RPC 适配器消费签发结果，不自填身份或接回 raw runtime/submit 入口。

- `novarocks/execution/kernel/src/exec/pipeline/dependency.rs`
  Operator dependency management.

- `novarocks/execution/kernel/src/exec/pipeline/schedule/**`
  Scheduling and observable event mechanisms.

- `novarocks/execution/kernel/src/exec/operators/scan/stream_source.rs`
  一个 scan Driver 直接 poll 同一条 Connector 流，每步最多消费一个输入块。
  宿主按轮次提供不透明的 `ConnectorTurn`，close 观察原 owner 的实际退出。
  Driver 在有可执行的下一步时按时间片让出，真实等待保留原事件与代次。
  见 [ADR-0313](docs/adr/ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md) 与 [ADR-0159](docs/adr/ADR-0159-driver-polled-connector-scan-streams.md)。

### 4.6 Exchange and Runtime

- `novarocks/execution/kernel/src/runtime/{exchange.rs,exchange/unit_ingress.rs,exchange_slots.rs}`
  接收实例保存准确 roster、累计信用与原 Work 预付。每个 Unit 具有独立对齐 backing，
  消费领取归还线路窗口，最后一个 Arrow 别名退出结算原 Work。无序输入逐项核对领取与实际移交；
  位置分片按物理 cut 的 `OrderedPerStream` 逐流连续移交。严格 EOF 等待每个实际交付。
  失败封闭仍沿 Worker 准确路由与 Task 首因。见
  [ADR-0311](docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)。

- `novarocks/execution/kernel/src/runtime/task/io/**`
  `exchange_edge.rs` 拥有 Installed/正常撤回门。逐流发送方以累计信用选完整 Unit 批次；
  `exchange_retained_payload.rs` 按原分配身份计量整个 Task 的待接管留存。原 Bytes 别名仍保管
  Work，直到实际退出。独立 End 经 Register，非空末批可附同一 End。
  `exchange_receiver.rs` 是应用接收 port，另有 `result.rs` 与 `commit.rs`。

- `novarocks/execution/kernel/src/exec/operators/exchange_source.rs`
  Source operator for an exchange node: decodes retained wire Units under
  the consumer driver and coalesces available rows. The execution edge
  publishes the exact per-stream handoff and the source verifies End.

- `novarocks/native-adapter/src/{exchange_data_plane.rs,exchange_transmitter.rs,exchange_grant_subscription.rs}`
  三项 RPC 方法的线路投影与传输，准确路由由 Worker `with_claimed_stream` 准入。
  Register 和 Subscribe 建立使用控制位，Deliver 使用数据位。订阅响应仍按实际 stream 寿命结算。

- `novarocks/native-adapter/src/backend_metrics.rs`
  从角色实际使用的同一个 `ExecutionRuntime` 读取原接收字节窗口与发送 scheduler；
  `exchange_flow_snapshot_available=0` 表示 Busy/Unavailable，不把旧值归零。
  分别观测实际 custody 准备与活跃的消费解码，观察用 Weak 保留原实例可见性。
  接收与发送分别采样，不可相加为原子退出或内存上界。窗口、输出缓冲留存与重放见 [ADR-0311](docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)。

- `novarocks/worker/src/result_buffer.rs`
  BE-local result buffering, retained budget and fetch behavior.

- `novarocks/native-adapter/src/{rpc_query_context.rs,worker_task_execution/participation_host.rs}`
  `InstalledParticipation` 持同节点按 QueryId 共享的 `QueryContext` 和本次尝试的首因槽。
  Task 准备打开原 `MemoryScope`，沿 Execution `runtime/task/resources.rs` 的真实资源退出
  释放 Task 引用。结果别名按实际寿命持原 scope。`active_tasks` 只作诊断，
  `ExecutionCustodyRetired` 仍以原执行 Scope 实际移除为前提。见 ADR-0218、ADR-0318。

- `novarocks/native-adapter/src/{exchange_transmitter.rs,runtime_filter_transport.rs}` 与
  `novarocks/execution/kernel/src/runtime/execution_services.rs`
  分别拥有带 `ExchangeCallActivity`、`RuntimeFilterSenderWork` 与 `TaskExecutionControl`
  的私有/受控提交入口。RF close 的本地分发栅栏与 sender 实际退出分别推进；
  sink IO shutdown 先封准入再等真实 live，停止等待不归还仍活责任。

- `novarocks/execution/kernel/src/runtime/runtime_state.rs`
  Runtime state for cache, runtime filters, and execution context.

### 4.7 Memory attribution and funding

- `novarocks/resource/memory/src/query_pool/**` owns the Worker pool, QueryId
  registry, Task scopes, residual transfer and per-attempt first failure.
  Ordinary allocations report from one 1 MiB thread slot. Drivers bind their
  original Task per turn. Query futures bind it per poll and actual destruction.
  Preparation and execution deliver the original failure at their safety points.
- `novarocks/resource/memory/src/lane/**` owns stable 64 B records, pointer-free 8 B
  `RecordRef`/ `FactToken`, allocation count and slot pin lifetime.
  `attribution/**` owns the size bands, thread bindings and explicit owner helpers.
  Scope closure transfers live bytes to residual. Final free uses the exact tail.
- `FundingDomain` and `WorkBackingCredit` retain the original prepayment and
  backing owners. Pool decrease signals wake original waiters outside the
  allocation hook. Root ACK advances the protocol. Outstanding send aliases
  continue to retain their prepaid bytes until physical exit.
- `novarocks-server/library/src/memory_observation.rs` installs
  `AttributingAllocator<Jemalloc>` (System without default features).
  Pool balances, attribution facts, allocator/cgroup/RSS and metadata estimates
  are independent observations. Coordinator exports process observations.
- See [ADR-0318](docs/adr/ADR-0318-account-worker-memory-by-trino-query-hierarchy.md),
  [ADR-0167](docs/adr/ADR-0167-size-banded-allocation-attribution.md) and
  [memory boundary](docs/guides/development/memory-boundary.md). Use
  `tools/ci/memory-model-checks.sh` for bounded Loom interleavings and Miri
  Tree Borrows checks of the actual allocation tail and final free.

### 4.8 Connectors / Catalog Backends / Filesystem

- `novarocks/server/coordinator/src/system_tables/**` 与
  `novarocks/server/coordinator/src/query_execution/completion_facts/system_source.rs`
  分别拥有系统表 Provider 与原语句快照 Source。目录行来自原 catalog generation，MV 行来自原产品事实；
  Source 保留原 typed pin、IO、CPU、Root 与结果窗口，借用取消后继续等真实退出。
  `novarocks/server/coordinator/src/server.rs` 组合静态注册表；`mv/domain/freshness.rs` 区分基表缺失、
  对象/版本变化和其它类型化读取失败。MV 管理状态由
  `system.runtime.materialized_view_states` 提供，统计由 `SHOW STATS FOR` 提供，BE 拓扑由管理 API
  `GET /novarocks/v1/workers` 提供；旧 SHOW 与作业列表已退出语句集合，见 ADR-0232。
  元数据列举与任务传输的固定额度退役范围见 ADR-0227；Joint 只记责，不提供回复总字节容量。

- `novarocks/catalog/types/src/{naming,schema}.rs`
  Neutral catalog naming and schema vocabulary. It contains no catalog runtime
  or provider authority.

- `novarocks/sql/planner/src/catalog/memory.rs`
  SQL-owned local `PlannerMemoryCatalog`; it stores private planner facts and
  materializes only SQL catalog-visible values.

- `novarocks/server/coordinator/src/catalog_application/query_catalog/**`
  Frontend-owned catalog membership and relation projection. The first table or
  view observation lives in the statement's `query_bindings.rs` scope. Historical
  lookup keeps the original Provider pin and derives its schema from the held
  metadata revision. Statement owners seal catalog observations after capture.
  A write session can still register the target it already admitted.

- `novarocks/connector/starrocks/**`
  Retired reference implementation. It is not registered by the Server
  provider manifest and provides no active product read capability.

- `novarocks/connector/iceberg/**`
  Iceberg control/execution contracts, catalog integrations, and storage facts.

  Iceberg 写出类型边界见 [ADR-0178](docs/adr/ADR-0178-iceberg-write-type-boundary-and-variant-layering.md)：
  `commit/write_stack/` 冻结完整目标 schema，`commit/frozen_write.rs` 投影 SDK writer schema，
  `commit/write_adaptation.rs` 适配执行输入；Variant/uuid 数据写出准入与逻辑 Variant 读取分别属于 Provider。
  CREATE / ALTER ADD 在所有格式版本递归拒绝新 Variant 列；已有表的 DELETE、合法普通键 equality delete、
  TRUNCATE 与普通 metadata 修改保留原边界。schema ALTER 先在同一代 generation pin 做 Provider 纯准入，再执行原 MV / DROP 保护。

  分区亲和配方与求值器在 `commit/partition_key.rs`，用同一写出适配和 SDK 分区变换。
  `commit/write_stack/control.rs` 冻结成形设置，`commit/data_writer/streaming.rs` 与
  `commit/data_writer/staged_paths.rs` 保管 rolling writer、闲置关闭与每文件成功写出字节。
  `commit/write_stack/execution.rs` 向原 Task 账本预留尚未落盘的 Parquet 编码估计。
  写集载体与解码对象沿 FE Internal 结果窗口计费。紧凑条目承接解码回执，
  索引键、删除效果与转换并存峰沿同一作者申请。回执随实际保管退出。
  根结果 32 MiB 分帧仍由原载体约束。文件政策与容量作者见
  [ADR-0235](docs/adr/ADR-0235-iceberg-write-layout-and-data-plane-capacity.md)。

  Iceberg 意图、依赖与字段契约见 [ADR-0171](docs/adr/ADR-0171-commit-operation-model.md)，产物责任、复用与有界发布事实见 [ADR-0234](docs/adr/ADR-0234-operation-owned-artifacts-and-bounded-publication-facts.md)。
  所有 Iceberg 写会话共用紧凑接收、滚动写出与条目覆盖。收敛后的接收与提交规则见
  [ADR-0262](docs/adr/ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md)。
  - `novarocks/connector/iceberg/src/commit/write_stack/receiving.rs` 保管所有 flavor 的接收状态。
    `novarocks/connector/iceberg/src/commit/write_stack/receiving/validation.rs` 核对片段的准确身份与归属。
    逐记录核对索引和删除效果，完整接收前没有新增 manifest。
  - `novarocks/connector/iceberg/src/commit/new_manifests.rs` 消费 operation 的紧凑 stage，
    按 spec 和内容类型顺序滚动写出并释放已写条目。首次完整核对条目覆盖，各轮保留 manifest 级核对。
  - `novarocks/connector/iceberg/src/commit/model/**`：不可变意图、逻辑/物理身份与继承字段；对象来源、写入与退休状态、覆盖记录及准确发布引用分别保留。
  - 普通行级 DML 在 `novarocks/connector/iceberg/src/commit/row_mutation_preparation.rs`
    冻结准入观察与隔离级别。FE 的 `catalog_application/query_bindings.rs` 为同句 Current 复用原观察。
    `commit/conflict_scope.rs` 消费读侧签发的被改写目标谓词事实与写出分区，
    `commit/dependency/window.rs` 为行级核对与 OPTIMIZE 共用连续窗口的 manifest 读取。行级规则见 [ADR-0244](docs/adr/ADR-0244-iceberg-row-dml-conflict-validation.md)。
  - `novarocks/connector/iceberg/src/commit/model/protocol.rs` 由操作声明窗口核对、提交前提与提交样式。
    `novarocks/connector/iceberg/src/commit/filter_delete.rs` 在本轮基准逐 manifest 应用过滤，供主分支 TRUNCATE 和元数据 DELETE 使用。
    `novarocks/connector/iceberg/src/catalog_control/maintenance_error.rs` 撰写公开提交失败消息。见 [ADR-0251](docs/adr/ADR-0251-iceberg-maintenance-commits-by-operation.md)。
  - `novarocks/connector/iceberg/src/commit/dependency/**`：按类别惰性读取 metadata、目标 ref 存活集和连续历史窗口，验证操作依赖。
  - `novarocks/connector/iceberg/src/commit/staging/**`：updates 前缀事实、ID 规范化、requirements 折算及 manifest-list 的实际 row-ID 分配。
  - `novarocks/connector/iceberg/src/commit/attempt.rs`：同一 operation 的单次提交循环；加载、依赖验证、稳定 stage ID 核对、准备与覆盖断言、单次派发及确定冲突重试，循环内不删除产物。
  - `novarocks/connector/iceberg/src/commit/operation.rs`：同一账本保管接管/自建对象、stage ID、按依据复用与不可逆退休；先登记后写入并等真实退出，终态按准确引用结清和并发删除，Unknown 与 ID 命中保留全部对象。
  - `novarocks/connector/iceberg/src/commit/write_stack/execution/cleanup.rs`：原 unsealed writer actor 持有准确 staged journal，首次清理启用现有 Provider 独立时间预算，保留原 scope、凭据与 I/O 能力；只在实际 DELETE 成功后移除原路径。Work 停止不取消已存在的清理义务，sealed 产物与 Unknown 仍保留原所有权及真实退出要求。

- `novarocks/connector/paimon/**`
  Paimon Provider 已暂停；保留配置、合约与私有 wire codec，catalog materialize 成功，
  目录与读取入口返回带恢复条件的 Unsupported，BE bind 明确拒绝。恢复须待 paimon-rust
  及其依赖支持 Arrow 60 与 zstd 0.14，再按 ADR-0138 恢复授权读取；见 ADR-0204。

- `novarocks/storage/fs/**`
  Connector-neutral authorized object-store access. Its process-local
  `StorageAuthority` acquires and renews vended material for the consumer that
  signs the object request; attempt access still verifies exact scope. See
  ADR-0151 before changing credential ownership or renewal.

---

## 5. Core Execution Flows

### 5.1 SQL and Connector Path

1. A Trino client submits SQL to the `coordinator` HTTP statement entrypoint.
2. The frontend owns session admission, catalog resolution, planning, and
   supervised statement orchestration and common logical execution assembly.
3. 持久表属于外部 Provider。Iceberg 拥有 catalog 与 mutation 真相；Paimon 保留注册
   与 catalog 投影，读取已暂停。恢复须待上游闭包支持 Arrow 60 与 zstd 0.14，
   并重新满足授权读取边界，见 ADR-0204。
4. Frontend 将完成的物理计划冻结成 compiled packages，连同准确的 Connector facts
   经 gRPC 提交到一个或多个 `worker` 进程。
5. BE hosts bind installed Connector execution instances and run Arrow batches
   through the pipeline/runtime stack.

### 5.2 Exchange Path

1. driver 编码一次并保留单 payload；同一 factory 的逐流 owner 通过 M07 内核发布 Unit/End。
   满待授予位置返回背压，不消耗新序号、不重新编码。授予后才公平取得实际请求的共享额度；
   请求未知则保原项重放，custody 与实际 RPC/Bytes 退出分别观察。
2. An exchange edge starts Closed and opens only after every frozen destination
   has an Installed fact or has normally withdrawn its exact input demand
   (`novarocks/execution/kernel/src/runtime/task/io/exchange_edge.rs`), so no frame
   can precede the receiver that counts it.
3. 活动 Exchange 数据路径仅有 `DeliverExchangeUnit`、`RegisterExchangeDemand`、`SubscribeExchangeGrants`。
   旧双向 `Exchange` 保留 Retired 空入口并直接返回 `unimplemented`；`ExchangeUnary` 已删除，旧消息字段永久 reserved。
   adapter 经 Worker 准确 claim 后接原接收 port：先拿唯一资格再运行原 decoder，重复只读累计事实；
   解码失败即使原 RPC 应答未知也交原 Task owner。退休不提前回收仍在解码的 slot。
4. The exchange source operator
   (`novarocks/execution/kernel/src/exec/operators/exchange_source.rs`) waits for every
   sender and authors Consumed only after the actual input consumes its final
   EOS; early withdrawal remains Withdrawn. MustDrain inputs cannot use ordinary
   demand withdrawal to authorize success or normal retirement. Pre-success
   validation, settled conclusion and the retirement re-read remain distinct.
5. On cancellation, `exchange::cancel_task` / `cancel_exchange_key` clear
   exchange keys and wake blocked waiters.

### 5.3 Distributed Task Execution Path

1. Query Application 的 `coordination/supervisor.rs` 保留原 query 身份来源与安装前准备；
   `novarocks/coordination/logical-execution/src/core.rs` 决定 activation、授权与恢复，FA installer
   从同一 reservation 续接原凭据。`query_execution/backend_execution_adapter.rs` 从准确 backend
   snapshot 冻结 Task graph；`novarocks/server/coordinator/src/task_execution/graph.rs` mints a `TaskIdentity`
   ({QueryExecutionId, StageId, TaskId, BackendProcessId}) per placement and a
   `ParticipationRef` ({QueryExecutionId, FrontendProcessId, BackendProcessId})
   per participating backend. A participation exists only where the scheduler placed
   a task, so the number of participants is a property of the plan and the
   splits, never of the cluster size.
   `coordination/schedule.rs` 消费显式 Singleton/ScanWork/Spread/FollowSources policy，
   独立决定 source、各 writer route 和 finish 的实例集合；driver DOP 使用同一 query options
   冻结的域。manifest 从同一准确 placement 分别冻结 writer 与按种类的 summary-source Task 集合；
   各集合均属于原 Task graph，同一 Task 可承担多个种类，完成义务不能互相替代或跨 attempt 拼接。
2. 纯逻辑核心决定恢复、结果可见性与计算就绪，纯 attempt 核心推进 Task/Participation 协议；
   Query Application 的监督执行器和注册表保同原 Backend/Relay/Consumer/Governance 与退出。
   Frontend Action 仍编排 prepare、领域 publication 和必要 finalize，FA 宿主只绑定原端口、
   工作、回执与实际析构。稳定 Source 在启动前接过同 Root 责任和访问能力，借用取消不丢原件；
   Ready、正常启动观察返回、原 F/captures 退出、Unknown 处置分别取证，机械 Closed 不当失败。
   Stop/Cleanup 经端口交给 attempt 由它自己停止 Scope；子 Scope 只表达所有权与退休顺序。
   ADR-0198 的就绪/publication 分离继续适用，三层分工见 ADR-0237；局部验证不证明整族分布式验证通过。
   `novarocks/coordination/attempt/src/core.rs` drives Establish and Task creation.
   The Frontend host dispatches the original effects through the shared runtime,
   pays each send generation, and retains the actual work and results through exit.
   Each operation gets one verdict per domain -- Apply / Idempotent / Older /
   Conflict -- and a domain never rolls back, which is why replaying the exact
   request is the prescribed recovery for an unknown outcome and a conflicting
   answer is fatal. `Accepted` proves Worker ownership before expensive
   preparation; `Installed` separately proves that local runtime installation
   completed. FE retains a per-backend deployment window W across Accepted or
   unknown RPC outcomes until Installed, terminal evidence or permanent
   stand-down. W must not exceed that exact backend descriptor's advertised
   per-participation preparation positions P.
   FE 只发送 compiled package。BE 的 `CompiledPackageInterpreter` 解码并局部编译，
   `RpcTaskExecutionHost` 绑定 Task 能力后准备 compiled pipeline；没有 v1 解码或树构造桥。
   BE 的 typed 能力拒绝沿 `TaskFailureCategory::Unsupported` 与
   `AttemptFailureClass::Unsupported` 传至 `[UnsupportedCompiledShape]`，不重试或重新规划。
   SQL 分析期缺 pure 实现保留 `[sql.analyze.unavailable_implementation]`。
   写完成要求完整 Root End、准确结果覆盖及各领域冻结 Task 的完成事实，并保留取消/deadline 否决。
   root seal 后原 Task 驱动继续推进严格尾部；所有 MustDrain 端点终态后才进入原 normal drain，
   不把 root seal 当成 source/writer 已完成，也不为普通读新增全参与者成功屏障。
3. Push exchange edges start Closed and open once every frozen destination has
   an Installed fact or has normally withdrawn its exact input demand
   (`novarocks/execution/kernel/src/runtime/task/io/exchange_edge.rs`), so no
   frame can precede the receiver that counts it.
4. `novarocks/coordination/worker-decisions/src/{control,participation}.rs` owns pure BE-local
   admission and lifecycle decisions. `novarocks/worker/src/control_runtime/**`
   connects the common `control-runtime` actor turn to original request, Task,
   preparation and host owners; it replaces the former TaskExecutionRegistry.
   A Task conclusion is first-wins with one refinement: an originating failure
   may replace the derived `Aborted(PeerTaskFailed)` placeholder exactly once.
   Accepted jobs enter a bounded fair FIFO; count, byte and per-participation
   preparation-position charges remain until the original preparation job
   actually exits, including after Installed or terminal publication.
   Converged Participations retain compact protocol facts through their request
   horizon, without an execution WorkObligation. Participations, tickets and inbound
   normal-close retention have no count/byte admission caps or early eviction.
   Process drain retires retained metadata without waiting for that horizon;
   it still joins every actual request, host action and physical holder.
   Task status observation uses one covered stream per Participation. Each
   subscription carries a nonzero generation and a source resume revision.
   See [ADR-0315](docs/adr/ADR-0315-resume-task-observation-by-source-revision.md).
5. Runtime-filter contributions and an operator's own counters ride
   `ReleaseParticipationAck`: release is the backend's own statement that every
   local task is a terminal record, and the Frontend Application drives it for every
   intent. The task protocol mints no participant proof or attestation -- a
   task's terminal *is* its own status.
6. 客户端沿准确 continuation URI 的 DELETE 请求取消，由 Query Application 原语句 owner
   续接 RPC `AbortParticipation`。HTTP 连接不是查询身份；旧连接寻址的 KILL / SHOW
   PROCESSLIST 在准入时 typed 拒绝。取消不代替原本地编排、远端 Unknown publication
   或 residual 的实际退出；稳定 owner 继续保管原责任与容量。见 ADR-0198、ADR-0217。

## 6. Core Data Structures (Current Implementation)

- `Chunk`: `novarocks/execution/kernel/src/exec/chunk/chunk_impl.rs`
  Arrow `RecordBatch` wrapper with `slot_id -> column_index` mapping and memory accounting.

- `BoundExprSet` / `ExprPort` / `ExprRoot` / `RootOrdinal`：
  `novarocks/scalar/expression-types/src/unit.rs`；端口声明精确输入，根声明定义、需求与作用域，
  定义身份局限于单元。常量池在 `novarocks/scalar/constant-types/src/pool_table.rs`，参数与求值区域
  在 scalar-types；它们是显式环境与结构事实，不授予运行能力。

- `CompiledExprSet`：`novarocks/scalar/expression/src/compiled.rs`。
  输入绑定使用作用域内的实际物理序号，作用域携带所有物理位置的完整类型。
  LocalProgram 持有编译单元表，节点和 sink 以 `ProgramRootRef` 引用（单元、根）。

- `LocalProgram`: `novarocks/execution/local-program/src/**`
  纯 compiled program；Task 的 exchange、scan、writer 与 sink 能力在 BE preparation 另行绑定。

- `RuntimeState`: `novarocks/execution/kernel/src/runtime/runtime_state.rs`
  Runtime context for cache and runtime filter behavior.

- `ExchangeKey`: `novarocks/execution/kernel/src/runtime/exchange.rs`
  Exchange routing key (`task_key_hi` + `task_key_lo` + `node_id`).

- `QueryResult`: `novarocks/query/statements/src/api/result.rs`
  Query-application result type consumed by the Trino adapter's result projection.

- `QueryExecutionId`: `novarocks/execution/types/src/query_identity.rs`
  Immutable query-attempt identity, shared across the process boundary.

- `QueryContext` / `MemoryScope`:
  `novarocks/resource/memory/src/query_pool/**` aggregates one exact QueryId
  on one Worker, with Task and named child owners. `InstalledParticipation`
  holds the current attempt's first-failure slot and RuntimeFilter scope.

- `TaskIdentity` / `ParticipationRef`:
  `novarocks/execution/types/src/identity.rs`
  The indivisible {QueryExecutionId, StageId, TaskId, BackendProcessId} a task
  is addressed by, and the {QueryExecutionId, FrontendProcessId,
  BackendProcessId} a backend holds on an attempt's behalf. Any component
  mismatching is fatal; neither is ever partially matched.

- `WorkerNodeRuntime` / `WorkerTaskControl`:
  `novarocks/worker/src/control_runtime/{node_bootstrap,node_api}.rs`
  BE application runtime and typed request ports. Pure decisions live in
  `novarocks/coordination/worker-decisions/src/**`; actual work, reports, capacity and
  physical exit live in the common `novarocks/control-runtime/src/**` and
  Worker host owners. A terminal protocol fact never proves actual exit.

---

## 7. Configuration and Runtime

### 7.1 Role directories

- `novarocks run --etc-dir <role-directory>`
- `novarocks all-in-one --coordinator-etc-dir <coordinator-directory> --worker-etc-dir <worker-directory>`

`novarocks-server/library/src/deployment_config/role_directory.rs` acquires each role's
Trino 484 `config.properties` and Launcher `node.properties`, plus the role-local
`novarocks.properties`, optional `secrets.toml` and selected subordinate files.
The winning `coordinator` property selects the role. The launcher chooses one
data directory from `--data-dir`, the literal `node.data-dir`, or the installation.
Configuration preview uses the same preparation.
Freeze winning source locations and authenticate public references field by field. See [ADR-0282](docs/adr/ADR-0282-role-local-trino-properties-preparation.md)
and [role deployment](docs/guides/deployment/standalone.md).

### 7.2 Common settings

- `node.environment` and `internal-communication.shared-secret` are required in both
  roles. Derived deployment domains bind JWT, KDF and membership. The original environment
  and installation ID belong to public HTTP and process launch observations.
  `novarocks.internal-communication.transport` defaults to authenticated h2c. `automatic` and `pem`
  add TLS 1.3/h2 to RPC. See
  [RPC trust](docs/guides/deployment/internal-communication.md) and ADR-0110.
- `http-server.http.port` selects each role's primary listener. FE SQL binds
  `127.0.0.1` at its explicit `novarocks.local-client.port`. HTTP supports 0 for
  OS allocation. GRPC uses fixed addressable ports.
- `novarocks.runtime.*`, `novarocks.cluster.*` and `novarocks.server.*` select
  registered typed settings. `app_config/role_settings.rs` supplies the role,
  units, defaults and original validation of each runtime leaf.
- FE owns SQLite and its application policy. Its default is
  `<node-data-directory>/novarocks/coordinator-state.sqlite`; its cluster ID is
  independent of RPC deployment trust.

- Iceberg catalog 写入属性
  `iceberg.max-partitions-per-writer` 为正 SQL INTEGER，默认 100。
  catalog session 属性 `max_partitions_per_writer` 可在 1 到该值间覆盖。
  `iceberg.target-max-file-size` 接受正字节数或带单位的大小，默认 1 GiB，
  表属性 `write.target-file-size-bytes` 优先。表属性 `write.parquet.row-group-size-bytes` 默认 128 MiB。
  这些属性经 catalog properties 与 FE 写会话冻结。示例见 [角色本地 Catalog 配置](docs/guides/deployment/catalogs.md)。
  `iceberg.add-files-procedure.enabled` 接受字符串 `true` 或 `false`，默认 `false`。
  [ADD FILES](docs/guides/iceberg-v3/dml.md#登记已有-parquet-文件) 按 catalog 启用，并使用原语句容量。

- Iceberg catalog 维护属性
  `iceberg.expire-snapshots.min-retention` 与 `iceberg.remove-orphan-files.min-retention` 各默认 7 天。
  同 catalog 的会话属性 `expire_snapshots_min_retention` 与 `remove_orphan_files_min_retention`
  分别覆盖下限，两个 EXECUTE 的缺省 `retention_threshold` 均为 `'7d'`。
  示例见 [角色本地 Catalog 配置](docs/guides/deployment/catalogs.md)。

- `query.client.timeout` defaults to 5 minutes and `query.max-length` defaults
  to 1,000,000 UTF-16 code units. The loopback SQL principal defaults to `root`.
  Loopback Host checks accept `localhost`, `127.0.0.1` and `[::1]` with an optional
  numeric port. The primary listener serves public probes and classified management reads.
  Each role installs its own catalog and credentials. Paimon read remains paused.

### 7.3 Local Test Environment (Iceberg REST + MinIO + Spark)

开发与验证默认在本机 macOS 上原生进行：在当前 worktree 编译、运行 nextest 与 SQL/System 套件，外部服务使用本节的 Docker fixture。plan 不指定运行环境，也不把被测程序的编译、测试或运行搬进 Linux 容器、虚拟机或远端机器。只有获批 plan 把某个验证点列为 Linux 加测点时，才用 workbench 的 `novarocks-aliyun-ecs-dev`（`.agents/skills/workbench/skills/novarocks-aliyun-ecs-dev/`）申请任务独占的临时阿里云 ECS，只验证这些点；加测点的写法见 workbench 开发工作流契约第 8.9 节。
Linux 加测机使用 Ubuntu 24.04 amd64 和同地域 OSS，安装器接收该任务的 `--object-store-config`；现有 Ubuntu 24.04 共享节点显式选择 MinIO profile。见[Linux 准备入口](tools/dev/README.md)与[按需 Rust 验证](tools/ci/aliyun_ci/README.md)。Linux 安装器的 prepare 负责安装和缺失 fixture 的创建；check 是显式手动诊断，env 只输出环境。fixture 推荐版本与 recipe 集中在 `docker/fixture-inputs/versions.json`。
已有 fixture 直接用，不做自动 digest/BOM/版本/健康/能力检查；只有确实缺失时按推荐构建。损坏、不完整或未知状态报错交人工维护，不自动重建、升级或清卷。
阿里云 Ubuntu 24.04 OSS profile 默认使用 6 路 Cargo、系统盘 16 GiB swap 和 `vm.swappiness=60`。制镜时预置开机服务，工作实例首次启动时创建自己的 swapfile。Linux 加测按候选 SHA 记录。


The canonical local test fixture lives at `docker/iceberg-rest/` and is also
the CI fixture for the `iceberg`, `iceberg-compatibility`, and `iceberg-rest`
SQL suites. The Codex workspace manifest at
`.codex/environments/environment.toml` points setup at this directory.

共享 Docker fixture 由机器 owner 管理：每个 daemon 使用固定 `nr-fixture-machine` 项目和 `nr-fixture-machine_iceberg_net` 网络，运行一组 MinIO、REST、rest-mv、Spark 与 mc。控制目录默认 `${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/fixture-machine`，管理命令可显式 `--root`；换目录不能在同 daemon 创建第二套。固定服务端口来自机器配置（默认28000..28005），FE/BE端口仍按worktree/harness分配。普通 `up.sh` 复用保存的 ready 机器，缺失时才按推荐创建，不检查当前推荐版本与运行环境是否一致。`fixture-runtime.sh check` 仅供显式手动诊断，普通 CI 不调用；固定全量 CI 机器可显式保存环境报告。已有机器的升级仍走显式 `upgrade`；输入变化不自动启动并存栈。原 daemon、generation、操作 scope 与真实退出约束继续保留。见 [ADR-0191](docs/adr/ADR-0191-machine-shared-fixture-and-bounded-scratch.md)。

Codex setup 的 `docker/iceberg-rest/up.sh --prepare-only` 不调用 Docker，只发布unbound入口并清除端点/镜像变量。真正消费者先运行正常 `up.sh`，使用保存配置并固定一次 publication；实际操作核对原 owner/generation/scope，不能扩张为全环境预检。离线prepare不证明健康，也不启动或修复机器。

`runtime/current` 定位本 worktree 的稳定入口，入口的 `published` 是唯一绑定提交点。消费者在启动时解析一次 publication，再 source 其中的 `env.sh`；所有配置路径指向同一不可变 publication。`NOVA_ENV_RUNTIME_DIR` 保存 SQLite 等稳定运行数据，不能拼接成 `NOVA_ENV_RUNTIME_DIR/env.sh`。推荐：

```bash
docker/iceberg-rest/up.sh
fixture_publication="$(python3 -c 'from pathlib import Path; print(Path("docker/iceberg-rest/runtime/current/published").resolve(strict=True))')"
source "$fixture_publication/env.sh"
```

Do not guess the NovaRocks server port. Always discover the active worktree
environment from the fixed generated entry:

```bash
source docker/iceberg-rest/runtime/current/env.sh
```

Important generated locations:

- `docker/iceberg-rest/runtime/current/env.sh`
  Shell exports for the active worktree. Prefer this for commands.
- `docker/iceberg-rest/runtime/current/manifest.json`
  Machine-readable endpoints, ports, Docker Compose project, warehouses, and config paths.
- `docker/iceberg-rest/runtime/current/README.md`
  Human-readable summary of the active worktree environment.

Important environment variables after sourcing `env.sh`:

- `NOVA_ENV_SHARED_DOCKER`, `NOVA_ENV_COMPOSE_PROJECT`, `NOVA_ENV_CONFIG_FILE`
- `NOVA_ENV_OBJECT_STORE_RUNTIME`, `NOVA_ENV_CATALOG_RUNTIME`, `NOVA_ENV_OBJECT_STORE_CONTAINER`
- `NOVA_ENV_REST_ENV_FILE`（本次 publication 的不可变 `env.sh` 路径）
- `NOVA_ENV_MINIO_PORT`, `NOVA_ENV_REST_PORT`, `NOVA_ENV_TRINO_PORT`
- `NOVA_ENV_REST_MV_PORT`, `NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI`
- `NOVA_ENV_SPARK_UI_PORT`
- `AWS_S3_ENDPOINT`, `AWS_S3_ACCESS_KEY_ID`, `AWS_S3_SECRET_ACCESS_KEY`
- `NOVAROCKS_ICEBERG_REST_URI`
- `NOVAROCKS_ICEBERG_REST_WAREHOUSE`
- `NOVAROCKS_ICEBERG_REST_MV_URI`, `NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE`
- `NOVAROCKS_COORDINATOR_ETC_DIR`, `NOVAROCKS_WORKER_ETC_DIR`
- `NOVAROCKS_SQL_TEST_CONFIG`
- `NOVAROCKS_SPARK_DEFAULTS`
- `NOVAROCKS_SPARK_REST_MV_URI`
- `NOVAROCKS_SPARK_V3_SMOKE_SQL`
- `NOVAROCKS_SPARK_SQL`

If the fixed entry is missing, initialize or inspect the environment with:

```bash
docker/iceberg-rest/up.sh --prepare-only
docker/iceberg-rest/status.sh
```

Start standalone against the generated config:

```bash
source docker/iceberg-rest/runtime/current/env.sh
NO_PROXY=127.0.0.1,localhost \
cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir "$NOVAROCKS_COORDINATOR_ETC_DIR" --worker-etc-dir "$NOVAROCKS_WORKER_ETC_DIR"
```

When backgrounding the server (e.g. inside an automated test driver), wait
for the readiness marker before issuing the first query — probing the Trino
port alone cannot distinguish a freshly-bound server from a leftover
process that already owned the port:

```bash
source tools/ci/lib/server.sh
LOG=/tmp/novarocks-server.log
NO_PROXY=127.0.0.1,localhost target/debug/novarocks all-in-one \
  --coordinator-etc-dir "$NOVAROCKS_COORDINATOR_ETC_DIR" --worker-etc-dir "$NOVAROCKS_WORKER_ETC_DIR" >"$LOG" 2>&1 &
SRV_PID=$!
# Wait up to 60 s for the server to bind. If bind fails the line never
# appears, the process exits with code 1, and `wait` surfaces the failure.
for i in $(seq 1 60); do
  if ci_read_all_in_one_ready "$LOG" "$SRV_PID"; then break; fi
  if ! kill -0 "$SRV_PID" 2>/dev/null; then
    echo "all-in-one exited during startup" >&2
    tail -20 "$LOG" >&2
    exit 1
  fi
  sleep 1
done
if ! ci_read_all_in_one_ready "$LOG" "$SRV_PID"; then
  echo "timed out waiting for local role readiness" >&2
  kill -TERM "$SRV_PID"
  wait "$SRV_PID"
  exit 1
fi
```

coordinator 绑定 Trino 客户端监听后，在 stdout 发出
`NOVAROCKS_READY`，其中 `role=coordinator`、`pid`、`process_id` 和 `trino_port` 来自本次实际进程。
后台启动的编排必须等到这一行再连接，端口取本次实际 marker；不能只探测一个可能已被其他进程占用的端口。
`NOVA_ENV_TRINO_PORT` 是本地 fixture 导出的 Trino 端口。

SQL runner 经 Trino HTTP 协议运行；生成配置的 `[cluster]` 使用 `host`、`trino_port`、`user`，拒绝旧 `port`、`password`。命令行使用 `--trino-port`，不再接受 MySQL、参照或 diff 参数。golden 与语料会话声明见 [SQL README](tests/sql/README.md#golden-格式)。
正向用例使用 [Trino SQL](tests/sql/README.md#sql-方言与用例作者)。退役语法用于具名拒绝用例，
runner 负责分句，`@expect_trino_error` 比较实际协议错误。

Run SQL tests with the generated runner config:

```bash
docker/iceberg-rest/up.sh
fixture_publication="$(python3 -c 'from pathlib import Path; print(Path("docker/iceberg-rest/runtime/current/published").resolve(strict=True))')"
source "$fixture_publication/env.sh"
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg --mode verify --cluster-mode cross-process --cluster-size 3
```

Run cross-engine Iceberg compatibility tests where Spark writes through REST
Catalog + MinIO and NovaRocks reads the table:

```bash
docker/iceberg-rest/up.sh
source docker/iceberg-rest/runtime/current/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg-compatibility --include-explicit --mode verify
```

Run NovaRocks-only Iceberg REST end-to-end smoke (no Spark, NovaRocks both
writes and reads):

```bash
docker/iceberg-rest/up.sh
source docker/iceberg-rest/runtime/current/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg-rest --mode verify
```

Generate an Iceberg format-v3 table through Spark against the same REST Catalog
and MinIO services:

```bash
docker/iceberg-rest/up.sh
source docker/iceberg-rest/runtime/current/env.sh
docker/iceberg-rest/spark-sql.sh "$NOVAROCKS_SPARK_V3_SMOKE_SQL"
```

Inside the Docker network, Spark must use `http://rest:8181` for REST Catalog
and `http://minio:9000` for object storage. NovaRocks should use the host
endpoints from `env.sh`. Do not mix container endpoints into NovaRocks catalog
SQL.

`docker/iceberg-rest/down.sh --runtime-only` 发布unbound，保留固定锁、SQLite及旧不可变publication。共享 `--purge` 不删除整个worktree的S3前缀；正常运行按原身份精确清理，崩溃遗留由显式 `fixture-runtime.sh sweep` 按TTL回收。benchmark根及全部对象（包括staging）受保护，不能按旧owner/data_locations删除。共享模式拒绝 `down.sh --docker/--volumes`。

机器维护使用 `docker/iceberg-rest/fixture-runtime.sh [--root <control-root>] start/status/upgrade/sweep`，不再提供多版本stop/delete或owner locator协议。升级保存maintenance，停止共享writers、轮换旧root并撤销原IAM/STS后，先移除准确旧REST实例/状态卷，确认absence并持久记录catalog屏障，再保持MinIO在线清理准确scratch，切换并记录实际创建目标后才提交ready，不附加全环境健康预检。失败保持maintenance，真实unknown不猜成功；历史项目/网络/卷不自动接管或删除。HMS拥有自己的项目与Derby卷，只接入机器的外部网络；私有stock/publication-hook保留原生命周期，vended只共享准确MinIO。

SQL/System/Spark/直接producer在首次scratch副作用前准入整次预算，默认3600秒、不得超过机器max-run（默认86400），原完整期限内预留300秒清理；嵌套继承同一run ID与期限。到期由原进程owner停止真实writer、确认退出并保留清理失败，不能只杀Docker客户端。scratch资源保留完整时间/run ID，`NOVA_FIXTURE_RUN_STORAGE`在开始前固定原run root与两个REST warehouse的run名称前缀；JDBC默认表/view位置、rename、显式位置与CTAS统一检查属于这三个范围，不依赖namespace location继承。正常/TTL递归删除文件前须完成跨两个共享REST的整运行catalog屏障及IAM撤销；未知命名不自动删除，共享Spark凭证不受运行IAM全面约束。只读READY warehouse保持原绑定。TTL默认604800秒，不替代正常teardown。

真实验收基准仍为 1FE+3BE；all-in-one 只作 smoke。普通入口不做环境预检；缺失输入按推荐构建，已有环境的实际失败保留原命令、退出和阶段，交人工维护，不因历史 fixture exit 75 改判为 BOM 前检 BLOCKED。原预算的零副作用拒绝、原 owner/generation/scope、IAM/catalog 屏障和真实退出仍由各 owner 严格维护。

---

## 8. Development and Testing Standards

Use [test governance](docs/guides/development/test-governance.md) for new or
materially expanded test assets, approval snapshots, attempt materials and the
boundaries of existing evidence. The common workflow contract owns the rules;
the guide supplies NovaRocks locations and operational responsibilities.

### 8.1 Language Standard

- User communication and design docs: Chinese
- Code comments/logs/errors/commit messages: English

### 8.2 Build Mode

日常构建使用唯一 `dev` 配置和当前 worktree 的 `target/`。规范检查点先执行
`tools/ci/dev-test.sh prepare logs/<attempt>/artifacts.json`，同次准备 workspace tests 和真实 bins；
常规 Rust 由 nextest 逐测试进程执行；定向选择用
`tools/ci/dev-test.sh test -E 'package(novarocks-memory) & test(=attribution_reconcile)'`，
原生列举用 `tools/ci/dev-test.sh list -E 'package(novarocks-memory)'`。
开发阶段用 `tools/ci/dev-verify.sh plan|run|resume|compose` 执行 Workspace 影响选择和 SQL/System 声明验证。
直接运行 nextest 时使用原生 filter，doctest 单独 `tools/ci/dev-test.sh doc`。
最终验证是目标提交的组合记录。必跑项按 approved plan 执行，未选 Workspace 常规项延后给准入，SQL/System 回归范围按联合全量的实际运行记录。
默认 4 slots、无重试、非 fail-fast；原生资源组约束重型进程测试，不机械传全局串行。
nextest 日常最低 0.9.148，正式工具固定 0.9.148；缺工具、缺必要输入或选择为空时明确失败。
日常准备后前台 exec nextest 保留 TTY；`local-full-ci.sh --cargo-only` 独立调用批处理，
保存原始 nextest/JUnit 与 doctest 结果、全部监护记录及 `execution-index.json`。
release 用于必要的产品接线/发布检查，不再维护第二套日常功能矩阵。

窄 `cargo test -p <owner>` 是允许的快速内循环；它可能改变 feature 统一和重链接集合，不能当完整规范图。
新 worktree 的首次依赖编译、底层库编辑后多个测试/程序的必要链接、IDE 私有 check 缓存都是实际成本。
旧 18s/32s 仅是历史观察；当前 opt 取舍须引用本轮原始构建材料，不承诺提速。
IDE 测试按钮与私有 target 配置、清理责任见 [测试治理](docs/guides/development/test-governance.md#ide-与缓存维护)。

### 8.3 Code Quality

- `python3 tools/ci/fmt-workspace.py --check`；开发时去掉 `--check` 执行格式化。开发与 CI 共用此入口：从 `cargo metadata --locked --no-deps` 的 `workspace_members` 读取第一方包，再显式传给 `cargo fmt --package`。
- 禁止 `cargo fmt --all` 和直接对 `vendor/` 运行 rustfmt，也不得格式化 vendor 后把差异当成本地补丁。`--all` 会递归选择本地 path 依赖；第一方代码通过 `#[path]` 引用 vendor 源码时，必须在第一方模块声明上加 `#[rustfmt::skip]` 阻止递归，不能向 vendor 加格式化专用补丁。
- `cargo clippy --workspace --all-targets -- -D warnings`（CI 严格 Clippy 阶段；CI wrapper 另固定 `--profile dev --locked --target-dir target`）
- `cargo build`
- 全局基线只放宽 Databend 与 RisingWave 共同放宽的项：`Cargo.toml` 的 `[workspace.lints.clippy] result_large_err = "allow"`，根 `clippy.toml` 的 `too-many-arguments-threshold = 10`；`large_enum_variant` 与 `type_complexity` 保持默认。新增局部例外使用带理由的 `#[expect(lint, reason = "...")]`，不新增 `#[allow]`。升级 `rust-toolchain.toml` 时，负责修复新诊断，或按相同对齐规则调整并写明理由。
- 根 `clippy.toml` 默认禁止裸启动 API，是禁用清单的唯一出处；新增共享 crate 没有近邻
  配置时自动受其约束。查询工作须走带原义务或 Worker 签发令牌的入口。
  服务 carrier 与已有凭证的私有提交点仅在最小位置写
  `#[expect(clippy::disallowed_methods, reason = "...")]`（类型禁令用对应 lint），
  不用共享 crate 全局 allow 绕过；例外必须说明真实 join/退出或服务移交边界。见 ADR-0218。
- Clippy 只读取离 crate 最近的一份 `clippy.toml`，不合并；修改根禁令时核对
  `rpc-trust`、`control-runtime-core`、`worker-decisions` 的现有近邻限制并同步根清单，
  保留各自额外 API 限制。已核实的 FE 专用 crate 和测试基础设施以自身配置明确豁免；
  任何新增 BE production 消费或共享职责都须重新审查，FE 接入共同监督后逐项收回。
  `allow-invalid` 不证明某第三方方法已被匹配；第三方内部启动的范围和已知限制见 ADR-0218。
- 改动 crate 依赖时参考 [Connector 与公共编解码](docs/guides/development/spi-boundary.md)、[StateStore](docs/guides/development/state-store-boundary.md) 与 [Memory](docs/guides/development/memory-boundary.md) 边界指南；依赖方向由 crate 结构与 review 维持，CI 不做依赖边界检查。
- 按影响面执行 nextest；独立 Cargo doctest，局部调试可用 `cargo test -p <owner>`

共享受管启动从 `ManagedCommand::new(payload)` 构造，monitor 持真实 Child 并负责失联回收；
成功路径检查 stop/wait 与所需原始日志断言后才释放诊断。普通 nextest 首次受管调用懒建材料租约，
纯测试不建 root/guard；嵌套 runner 由外层先 `ensure_run_retention(deadline)`。
完整 UTF-8 行实时诊断上限 1 MiB，原始双流日志和完整 capture 不因此截断。
容器的运行状态/正式材料根必须显式挂载支持的本地文件系统；overlay 不作锁语义 fallback。
直接 Cargo/IDE 获得相同库级回收，不自动获得 nextest 隔离或正式汇总。
范围、保留规则和 Linux 验证状态见 [test-support README](tests/test-support/README.md)，
原始结果接口见 [CI README](tools/ci/README.md)，修改这些边界前读 ADR-0184。

### 8.4 SQL Regression Tests

The SQL runner is under `tests/sql/runner`; its only suite root is `tests/sql/correctness`.
It requires a running NovaRocks FE with the Trino HTTP entrypoint. Do not assume a fixed port in Codex
workspaces; source `docker/iceberg-rest/runtime/current/env.sh` when that
entry exists.

**Start standalone (no external FE needed):**

Use the generated FE and BE role directories or copy
`novarocks-coordinator.example/` and `novarocks-worker.example/`. Load the fixture environment
for the examples' Iceberg REST catalog and check the pair before startup:

```bash
target/debug/novarocks all-in-one \
  --coordinator-etc-dir ./novarocks-coordinator.example --worker-etc-dir ./novarocks-worker.example \
  --print-config --format json
```

```bash
# Debug: fast compile, slow query (for fix verification)
NO_PROXY=127.0.0.1,localhost cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir ./novarocks-coordinator.example --worker-etc-dir ./novarocks-worker.example

# Release: check a release artifact; daily suite runs use dev
NO_PROXY=127.0.0.1,localhost cargo run --release -p novarocks-server -- all-in-one \
  --coordinator-etc-dir ./novarocks-coordinator.example --worker-etc-dir ./novarocks-worker.example
```

When the local test environment is active:

```bash
source docker/iceberg-rest/runtime/current/env.sh
NO_PROXY=127.0.0.1,localhost \
cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir "$NOVAROCKS_COORDINATOR_ETC_DIR" --worker-etc-dir "$NOVAROCKS_WORKER_ETC_DIR"
```

When starting a server manually inside a Codex worktree, prefer the generated
config so its configured Trino port cannot collide with another worktree.

**Run test suites:**

Non-isolated runs require an explicit runner config with fixture endpoints and
the exact publication env file. The default config does not supply them.

```bash
source docker/iceberg-rest/runtime/current/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite <suite> --mode <verify|record> [--query-timeout 60] [-j 4]
```

With a generated runner config:

```bash
source docker/iceberg-rest/runtime/current/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg --mode verify --cluster-mode cross-process --cluster-size 3
```

Suites are discovered from `tests/sql/correctness/`; ask the runner for the
current list with `--list-suites`.
`trino-reference` is explicit-only and uses 1FE+3BE with REST/MinIO.
Its Trino reference is declared in `docker/fixture-inputs/versions.json` and
created on demand by the common input builder. Each reference run is bound under ADR-0231.
The SQL grammar source for this cutover is recorded in [ADR-0241](docs/adr/ADR-0241-sole-trino-sql-dialect-and-closed-syntax-extensions.md).
`tests/sql/correctness/README.md` lists each suite's default feature, tier and
prerequisites. Use the runner's `--list-declarations` for member selection.
`ssb`, `tpc-h` and `tpc-ds` are explicit-only
dataset correctness suites in this same root. They require prepared READY inputs,
`--cluster-mode cross-process --cluster-size 3` and explicit
`--cluster-launch-profile performance`. That launch profile selects the clean
harness configuration; it does not measure performance. The consumer only checks
inputs, runs suite init/cases/cleanup and owns actual FE/BE shutdown.
Cluster mode and backend count come from runner CLI; no suite owns an alternate runtime.

**Run specific cases:**

```bash
source docker/iceberg-rest/runtime/current/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite join --only join_cross_join_small,join_array_type --mode verify
```

Run a system scenario from the shared role templates:

```bash
cargo run -p novarocks-system-test-cli --bin novarocks-system-tests -- \
  --binary target/debug/novarocks --role-template-dir tools/ci/fixtures/system-scenarios-base \
  --only connector/static-catalog-placement --artifact-root logs/system/static-placement
```

### 8.5 Test Scope Selection

开发阶段的 Workspace/Rust 按实际影响选择，保留 Cargo owner、runtime input、原生 `rdeps()`、具名阶段、作者义务及延后记录。共享类型、
wire、持久格式或公共契约按已知领域扩大，真正无法界定的 Workspace 影响才广选。SQL/System 验证计划声明的功能与真实测试输入义务。
声明范围外的回归发现由联合全量承担。已获批计划的明确必跑项仍须执行。

Development, PR admission and post-merge full verification have different
collections and evidence rules. Admission uses the enabled subset of the fixed regular collection on
the merge-group commit, from the current formal attempt; it does not read the
impact graph. `tools/ci/baselines/admission-scope.json` declares activation and
reports pending/enumeration gaps. The Admission workflow supplies the required
`admission` check once the merge-queue ruleset is separately authorized and enabled;
local rehearsals do not establish activation. PRs also run the independent,
non-required `pr-validation` check on their test merge SHA, reusing the complete
cargo-only execution steps and material upload. Its evidence remains diagnostic;
preserve real failure/cancellation status and keep it out of required checks.
The independent `precheck` remains fast feedback. PR-number concurrency cancels
only each PR check's superseded runs. See
[ADR-0188](docs/adr/ADR-0188-optional-pr-validation-and-formal-admission.md).
Full verification runs every maintained unit and
required mode in the current attempt and registers failures. G17 owns the formal
platform, merge gate and scheduling. Local runs, including an admission rehearsal,
do not establish formal admission. See [layer rules](docs/guides/development/test-governance.md#三层验证与证据组合).

用 `tools/ci/dev-verify.sh plan --base origin/main --declaration "$decl"` 离线预览成员、入选理由、Workspace 缺口及运行前提。
`run` 冻结声明和选集，并在启动集群或 fixture 前完成所有选中侧的原生只读预检。每个有活动成员的 SQL/System 侧调用一次 runner，
共享该侧的 `--fixture-budget-secs`，原有父期限和清理预留继续生效。`resume` 只在当前 worktree 的同一运行内补未完成的义务。
未完成侧在旧资源收束确认后整侧重跑。`compose` 读取原生材料。全空义务返回 `NO_OBLIGATIONS` 和退出码 0，确认通过须读取状态。
详见 [CI README](tools/ci/README.md#development-selection-and-evidence-composition)。

Run one verification command at a time in a worktree. Keep its source and
prepared programs stable during verification. Use another worktree for concurrent
builds or edits. The tool records HEAD and porcelain at preparation, attempt end
and resume. A recorded source change invalidates the development run. Starting
a new run ends the previous run's eligibility for resume.

**Rust: choose the affected owner for the narrow edit loop.** Every first-party crate lives
in the single root workspace. Narrow `cargo test -p <crate>` may change feature
unification; a missing narrow-graph prerequisite must stay visible and cannot
be treated as evidence about the complete graph. Use the standard workspace
nextest entry with native filters for formal graph coverage. The packages
under `vendor/` own separate workspaces and locks and are out of scope
unless you edited them.

| Change lands in | Run at least |
|---|---|
| `novarocks/sql/planner/**` (analyzer, optimizer, planner, function registry) | `-p novarocks-sql` |
| `novarocks/sql/parser/**` (Trino syntax, AST, printer) | `-p novarocks-sql-parser` |
| `novarocks/execution/kernel/**` (operators, expressions, pipeline, exchange, runtime filter) | `-p novarocks-execution` |
| `novarocks/scalar/expression/**` (pure unit compilation) | `-p novarocks-expression`，并按实际调用接缝选择 LocalCompiler、Execution 或 FE 必需常量 owner |
| `novarocks/coordination/logical-execution/**` | `-p novarocks-logical-execution`; port or host changes also cover their actual AP/QA/FA consumers |
| `novarocks/server/coordinator/**`, `novarocks/query/statements/**`, `novarocks/catalog/service/**` | that crate, plus `-p novarocks-worker -p novarocks-native-adapter` when the change crosses the FE/BE boundary |
| `novarocks/worker/**`, `novarocks/native-adapter/**` | `-p novarocks-worker -p novarocks-native-adapter` |
| `novarocks/connector/<name>/**` | that connector crate, plus `-p novarocks-fs` when authorized object-store access changes |
| `novarocks/state-store/**` | the touched backend crate plus `-p novarocks-state-store` |
| `novarocks/cluster/types/**`, `novarocks/catalog/types/**`, `novarocks/scalar/types/**`, `novarocks/scalar/constant-types/**`, `novarocks/connector/api/**`, `novarocks/execution/types/**`, `novarocks/coordination/types/**`, `novarocks/scalar/expression-types/**`, `novarocks/*-codec/**`, `novarocks/rpc/proto/**` | the whole workspace: a shared vocabulary or wire format has no bounded blast radius |

**SQL/System 成员与容器。** 原生 `--list-declarations` 列出成员、功能和自有输入。专有测试文件变化触发所属存活成员，
包括删除用例仍依赖的预期 golden。对每个改动的容器写一条说明和理由，成员取 `"all"`、完整 ID 数组或 `[]`。
空数组只用于该改动确实不产生该容器的成员义务。容器的角色由用途决定。直接诊断仍可使用原跑法，准入与全量按 SQL suite、
System 场景归组。功能及 suite 表由原生列举生成，见 [测试治理](docs/guides/development/test-governance.md#功能声明发现与开发入口)。

**统计范围与成本。** 测试目标随 workspace 变化；用 `cargo metadata --locked --no-deps --format-version 1`
统计当前成员和声明目标，用规范准备的 Cargo artifact 统计实际启用的测试与程序，二者不混为 case 数。
SQL 用已准备 runner 的 `--list-suites` 与所选 suite manifest；成本记录实际拓扑、fixture 与退出，
不沿用固定二进制、suite 或 case 数量作为当前事实。

**Investigate timing failures with evidence.** Credential-expiration checks
such as `provider_pool_evicts_vended_provider_at_credential_expiration`
(`novarocks/storage/fs/src/access.rs`) and the `managed_process` family
(`tests/test-support/src/managed_process.rs`) can warrant investigating load,
readiness and signal timing. Their names or time constants do not establish a
cause. Preserve the original failure and actual load/process observations;
record isolated reruns separately. A pass when run alone means the failure was
not reproduced in that attempt. Concurrent load, even when observed, does not
by itself exclude a product race or justify calling the failure noise.

Dispositions live in `tools/ci/baselines/dispositions.json`. Known failures
require an exact default SQL case and a supported failure fingerprint, reason,
owner and expiry; they cannot excuse Rust assertions, timeouts, missing execution
or cleanup violations. Keep an approved disposition separate from this run's raw
failures; a same-input failure and pass remain inconsistent, and targeted passes
must not overwrite a full run's raw result. See [failure and evidence boundaries](docs/guides/development/test-governance.md#失败与结论边界).

For SQL suites, read the first failure rather than the failure count: one
failing statement can leave the shared server in a state where later cases fail
for reasons of their own, so the count overstates the problem. Re-run a
suspected case against a clean server before attributing it to the change.

### 8.6 Rust Test Organization

Where a Rust test lives, what it may depend on and who supplies its input are
decided by the [Rust test organization guide](docs/guides/development/rust-test-organization.md).
Existing neighbours predate it and are not examples. Before writing a test,
choose its layer ([layer selection](docs/guides/development/rust-test-organization.md#选层)):
an end-to-end statement result belongs to the SQL suites and a single
function's values to Functions. Then answer the
[placement procedure](docs/guides/development/rust-test-organization.md#放置判定程序):

1. Whose property does the assertion protect? The crate that must change when
   it fails owns the test. Judge each test function by the production entries
   it calls, not by its file, file name or imports.
2. Are all needed crates allowed? The owner may depend on its production
   dependency closure, domain testkits of that closure, mechanical test support,
   and the input-contract producers the guide lists for it (today only
   Execution, which may use local-compiler and physical-plan). Across a
   composition with no production edge, a test whose expectation is stated
   against upstream raw input, such as SQL text evaluated in Execution, and
   whose property the layer table assigns to the seam goes to the seam test
   package (`tests/compile-to-execute`).
3. Can the assertion and its input be expressed through the public API? Then
   it is a public-contract test in `<crate>/tests/it`, the first choice. Only a
   test that must observe an internal property, or whose input can only be
   built through private items, stays white-box under `src/`, and it states
   what it observes. Do not widen production visibility or add `*_for_test`
   entries for the crate's own `tests/it`; a test that needs the crate's own
   testkit must be in `tests/it`.
4. Does it need a target-level property (custom harness, global allocator,
   `required-features`, or a build-wide mode such as Loom)? Only then a
   standalone integration target, one per identical reason per crate; a test
   that also needs private items stays under `src/`. nextest groups, timeouts
   and Miri are selected by test name and are not target-level reasons.
5. Does an existing subject file at the canonical location already cover this
   behaviour axis? Add the case there; do not add cases to legacy-layout files.
6. Where does the input come from? Take the nearest sufficient rung of the
   fixture ladder. Support used by other crates' tests is exposed by its nature:
   a development-cfg thin entry, a gated testkit module, or a testkit crate.

New tests must not add flat `foo_tests.rs` siblings, new
`#[cfg(test)] mod xxx_tests;` lines in a production `mod.rs`,
one-binary-per-file integration targets, or dev-dependencies outside the
allowed set above.

Existing tests are not migrated in batches. A change that alters the behaviour a
legacy test protects, retires what it tests, or replaces it with new tests
migrates that test in the same change, following
[migrating existing tests](docs/guides/development/rust-test-organization.md#存量测试的迁移):
judge it per test function, rewrite it onto the public entry where possible,
delete the replaced test, and record, in the plan and the PR description,
which test now asserts each protected property or which retirement ends it.
Untouched legacy tests stay as they are. The guide wins where this summary and
the guide differ.

## 9. Suggested Starting Points for Typical Changes

- **工作签发、退出与启动入口**：先读 ADR-0218，再看
  `novarocks/control-runtime/src/{exit_work.rs,exit_custody.rs,obligation.rs}`、
  `novarocks/worker/src/host.rs`、
  `novarocks/worker/src/control_runtime/participation_host/work_issuer.rs` 与
  `novarocks/native-adapter/src/worker_task_execution/participation_host.rs`。
  Task 实际资源退出见 Execution `runtime/task/resources.rs`；
  sink、RF、exchange 与 scan 分别沿自身受控入口和原 join owner。
  裸启动禁令查根 `clippy.toml`，近邻配置不合并；先确认实际 owner 与生命周期，
  不把协议 terminal、取消请求、guard 计数或源码形状当退出证明。

- **SQL / parser / planner changes**: use `novarocks/sql/parser/src/{parser,printer}/`
  and `novarocks/sql/parser/tests/it/` for syntax. Analysis and planning start in
  `novarocks/sql/planner/src/{analysis,analyzer,semantic}/**`,
  `novarocks/sql/planner/src/optimizer/**` and `novarocks/sql/planner/src/planner/**`.
  完成物理计划的 C/B 等待图、输入消费分类与 SCC 的单一作者是
  `novarocks/execution/physical-plan/src/wait_graph.rs`；SQL 原 `distributed/build/wait_graph.rs`
  保留 facade，`contract_lowering.rs` 在冻结前解除可选 RF 等待或准确拒绝必需数据环。
  FrozenPlan 验证使用同一作者重新核对实际 activation，不静默解除等待；观察式入口的图阶段
  沿原调用者 checkpoint，不能回落到 plain 验证或宣称其他 legacy 验证遍历也已受控。
- **表达式单元契约/编译**：先读
  [ADR-0238](docs/adr/ADR-0238-self-contained-expression-units-and-explicit-environments.md)，
  从 `novarocks/scalar/expression-types/src/{unit,builder,claims,request}.rs` 开始，编译入口在
  `novarocks/scalar/expression/src/compiled.rs`。节点端口、根及关系站点由 physical-plan 核对。
  SQL 降级调用表达式层的标量调用作者，并保有关系调用站点和来源核对。
  package 冻结和 BE 解码阶段只校验原始事实。折叠与标量调用作者见
  [ADR-0242](docs/adr/ADR-0242-constant-folding-compiles-expression-units.md)。
  `novarocks/server/coordinator/src/query_execution/required_constant_eval.rs` 直接编译必需常量的
  零端口单根单元，在同一原语句工作范围内求值。
- **Package decode / compiled preparation**：从 `novarocks/execution/plan-codec/src/physical_package_v2/**`、
  `novarocks/native-adapter/src/backend_task_execution/{compiled_package.rs,execution_host.rs}`
  与 `novarocks/execution/local-compiler/src/**` 开始；Task 能力投影见 `compiled_scan_binding.rs`、
  `compiled_writer_binding.rs`、`compiled_runtime_filter.rs`，pipeline 见 Execution
  `exec/pipeline/builder/compiled.rs`。先读 ADR-0185，禁止恢复 v1 decoder/构造桥。
- **Trino protocol behavior**: inspect `novarocks/query/trino-http/src/{server,driver,registry,body,error_mapping}.rs`;
  read ADR-0203 and ADR-0217 before changing page acknowledgement or completion projection.
- **DDL/DML behavior**: inspect `novarocks/query/statements/src/sql/**` for
  admission and routing, then the specific flow under
  `novarocks/server/coordinator/src/query_execution/dml/**` (`insert.rs`,
  `delete/**`, `mutation_flow.rs`, `truncate.rs`, `add_files.rs`,
  `iceberg_writer.rs`); catalog/table DDL is in
  `novarocks/server/coordinator/src/catalog_application/statement.rs`.
  Current governed statement custody starts at `novarocks/server/coordinator/src/query/statement_action.rs`;
  inspect the read/write/mutation/CTAS/MV Actions, shared `statement_computation.rs` and
  `statement_publication.rs` in that directory. Provider rewrite session custody is in
  `query_execution/distributed_rewrite.rs`; the former empty `QueryExecutionService` injection
  chain is retired.
  Common logical execution policy and identity are in `novarocks/query/statements/src/coordination/**`.
  Preserve cumulative effects through `novarocks/query/statements/src/api/result.rs`
  and Trino success/error projection; consult ADR-0198 and ADR-0217 before changing these boundaries.
  资源修改沿原 worker、Transport 与结果预算 owner；保留 typed Source、完整 D 和实际退出证据。
  局部组件通过不证明真实 FE/BE 调用面或最终全工作区验证完成。
- **Iceberg 数据文件成形与写集容量**见
  [ADR-0235](docs/adr/ADR-0235-iceberg-write-layout-and-data-plane-capacity.md)。
  路由从 Provider `commit/partition_key.rs` 到 SQL `planner/distributed/build/contract_lowering.rs`，
  在 LocalCompiler `lowering.rs` 冻结局部布局，由 RPC 适配器的 `compiled_writer_binding.rs` 绑定执行能力，
  由 Execution 的 `write_layout_key.rs`、`write_spread.rs` 与原写入交换消费。
  配置和 writer 生命周期见 Iceberg `catalog_config.rs`、`commit/write_stack/{control,execution}.rs`。
  FE 回执见 `novarocks/server/coordinator/src/query_execution/write_result.rs` 与
  `novarocks/server/coordinator/src/query_execution/write_session/computation.rs`。
  写集回执、operation 账本及建表回执附件各自保留真实所有权和退出边界。

- **Iceberg 提交、冲突与清理**：从 `novarocks/connector/iceberg/src/commit/{model,dependency,staging}/**`、
  `commit/attempt.rs`、`commit/operation.rs` 和 `commit/write_stack/control/publication.rs` 开始。
  紧凑接收先读 [ADR-0262](docs/adr/ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md)，
  对照 `novarocks/connector/iceberg/src/commit/write_stack/receiving.rs` 的交接与
  `novarocks/connector/iceberg/src/commit/new_manifests.rs` 的 stage 持有、滚动写出和沿用。
  普通行级提交按 [ADR-0244](docs/adr/ADR-0244-iceberg-row-dml-conflict-validation.md) 核对准入观察、
  `commit/conflict_scope.rs` 的冲突范围及 `commit/dependency/window.rs` 的共用窗口输入。
  `commit/model/protocol.rs` 声明按操作的校验与条件，`commit/filter_delete.rs` 为 main TRUNCATE 和元数据 DELETE 准备按过滤删除。
  核对通过后在实际提交基准上定位移除条目。确定的 Catalog 竞争按原 operation 预算重试并沿用新增产物。见
  [ADR-0251](docs/adr/ADR-0251-iceberg-maintenance-commits-by-operation.md)。
  单次派发结论由 `commit/attempt/observation.rs` 的 journal 拥有，prepared owner 在 `catalog/publication_dispatch.rs`；冻结恢复载荷与桥接证据在 `commit/recovery.rs`、
  `commit/attempt/observation.rs`。REST CTAS 和普通 CREATE TABLE 由 `catalog/rest.rs` 选择最终位置。
  `catalog_control/staged_create/publication.rs` 在一次 assert-create 中发布 CTAS 初始化与追加。
  零行 CTAS 发布空 append，零行 INSERT 跳过提交。普通 INSERT 的 writer 条件只核对默认分区规范。
  MV 全量刷新与重分区在同一次基准 CAS 中依次发布 delete 和 append。
  读 [ADR-0171](docs/adr/ADR-0171-commit-operation-model.md)、[ADR-0179](docs/adr/ADR-0179-iceberg-publication-lifecycle-and-evidence.md) 与 [ADR-0198](docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) 后再改身份、字段继承、派发或清理授权。
  BE seal 先不可回退撤销 writer 删除权；FE 收齐后做本地交接。缺产物清单不能报 cleanup Complete。
  精确 operation-owned cleanup 与扫描 GC 各自使用原授权。显式 `EXECUTE remove_orphan_files`
  由原 Iceberg Provider 核对准确表对象、固定截止时间、完整有效文件名后逐批删除，
  保留已确认的部分回执直至实际退出。自有 ref 成熟回收、首次观察状态族与无表锚 CTAS 根扫描均已退役。
  CTAS 确定失败时由原写会话或建表 operation 按准确所有权处理对象。Unknown 和崩溃遗留对象保留。
  写语句沿原查询或会话期限，Connector 请求及清理仍各按原有期限和预算运行。
  三项元数据维护的提交、删除与 SQL 结果契约见 [ADR-0243](docs/adr/ADR-0243-statement-authorized-iceberg-metadata-maintenance.md)。
  必要业务事实与原 receipt/cause 由同 canonical `ConnectorWriteNeededReady` Arc 保管；
  `query_execution/write_session/publication_call.rs` 保留同一 Provider F 到真实退出，安全 GC 由同 Call 的残留继续驱动。
  NeededReady、cleanup Pending/Observed、实际 F 退出及库存 Disposed 不可互换；封存必要 finalize 失败不能授权最终 CTAS publication。
- **Execution semantics/operator behavior**：先核对 `novarocks/execution/local-compiler/src/**` 和
  `novarocks/execution/local-program/src/**`，再看 Execution `exec/pipeline/builder/compiled.rs`、
  `exec/operators/**`；`exec/node/**` 仍有共享值类型和运行能力，不能当旧树整片删除。
- **Scheduling/parallelism**: inspect `novarocks/execution/kernel/src/exec/pipeline/**`.
- **Exchange behavior**: inspect `novarocks/execution/kernel/src/runtime/exchange.rs`,
  `novarocks/execution/kernel/src/runtime/task/io/**`,
  `novarocks/execution/kernel/src/exec/operators/exchange_source.rs`, and
  `novarocks/native-adapter/src/{exchange_data_plane,exchange_transmitter,exchange_grant_subscription}.rs`.
- **Statistics collection/publication**: inspect
  `novarocks/server/coordinator/src/statistics/{application,attempt_executor,service,read,publication}.rs`,
  `query_execution/statistics/preparation.rs`, and `query_execution/internal_result_cpu/scoped_statistics.rs`.
  Follow the original statement Root, query permit, captured binding, CPU/Provider source and retained result through actual exit;
  `query_execution/maintenance/io_admission.rs` separates ordinary refusal from actual quiescence.
  Structural migration does not establish whole-family cluster qualification or resolve recorded failures.
- **Materialized views**: inspect `novarocks/server/coordinator/src/query/{mv_action,mv_read_action}.rs`,
  `novarocks/maintenance/mv/src/{service,process_runtime}.rs` and
  `novarocks/server/coordinator/src/mv/service.rs` for Action routing, the product gate,
  process-local readiness and provider activation. Provider publication, Current projection,
  cumulative effect, necessary finalization and physical retirement retain separate facts.
  MV query rewrite is an optimizer concern under `novarocks/sql/planner/src/optimizer/**`.
- **Distributed task execution**: 先读
  `novarocks/coordination/logical-execution/src/**` 的逻辑授权/恢复政策、
  `novarocks/coordination/attempt/src/**` 的单次协议与 `novarocks/coordination/types/src/**` 的被动消息；
  QA 的 `novarocks/query/statements/src/coordination/{supervisor,runtime_registry}.rs` 与
  `coordination/executor/**` 只准备、安装、监督执行并保原注册/退出。FA 的
  `novarocks/server/coordinator/src/control_runtime/logical/**`、
  `novarocks/server/coordinator/src/task_execution/host/port/**` 和
  `novarocks/server/coordinator/src/query_execution/backend_execution_adapter.rs` 持原链接、
  端口与受控 I/O/析构。随后看 `novarocks/worker/src/control_runtime/**`、
  `novarocks/control-runtime/src/**`、`novarocks/control-runtime-core/src/**`、
  `novarocks/native-adapter/src/task_protocol.rs` 与 `novarocks/execution/kernel/src/runtime/task/**`。
  保持 Installed/normal-close 的准确 edge-open 门与各域 Apply/Idempotent/Older/Conflict；
  不能恢复桥、第二 owner 或 standalone direct-call。共享运行时不承载领域决定，宿主 failure cut
  冻结一次且不续远端预算；见 ADR-0198、ADR-0230 与
  [ADR-0237](docs/adr/ADR-0237-pure-logical-execution-and-original-host-custody.md)。

- **Connector behavior**：读取 `novarocks/connector/**` 与 `novarocks/storage/fs/**`。
  sealed manifest 注册 Iceberg 与 Paimon，Paimon 能力已暂停；
  恢复须待上游支持 Arrow 60 与 zstd 0.14，并满足 ADR-0138，见 ADR-0204。
  StarRocks is retired and must not be restored through a local-binding config
  or runtime fallback.
- **Connector scan execution**：从
  `novarocks/connector/api/src/connector/read_stack/page_stream.rs` 查看流契约和 `ConnectorTurn`。
  `novarocks/worker/src/typed_connector_runtime/stream.rs` 在同一流内管理 split 领取、
  后继预备及退出。 `novarocks/execution/kernel/src/exec/operators/scan/stream_source.rs`
  使用宿主观察区分协作与外部等待。每个 scan Driver poll 一条流，fan-out 由 builder
  在 scan 分支内装配，原 close 观察真正退出。
  见 [ADR-0313](docs/adr/ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md) 与 [ADR-0159](docs/adr/ADR-0159-driver-polled-connector-scan-streams.md)。
- **FE/BE interface behavior**: inspect `novarocks/server/coordinator/src/**`,
  `novarocks/query/statements/src/**`, `novarocks/worker/src/**`,
  `novarocks/native-adapter/src/**`, and the neutral contracts under `novarocks/connector/api/**`
  (Connector) and `novarocks/state-store/api/**` (StateStore). Those two
  provider domains are separate compilation units: the StateStore contract does
  not depend on Arrow or on the Connector contract, and its shared test
  mechanics live in `novarocks/state-store/testkit/**`, which no production
  crate may depend on. See `docs/guides/development/state-store-boundary.md`.
- **Optimizer observability / plan-shape regression**: see
  `novarocks/sql/planner/src/explain/**` for the EXPLAIN formatter (Normal/Verbose/Costs/
  Analyze). `EXPLAIN ANALYZE` returns a query-level Planning/Execution/
  Rows header above the Verbose plan; per-operator runtime stats are a
  follow-up. Verbose/Costs/Analyze append a stable `stats={rows=N}`
  trailer to each physical node. `SET SESSION disable_optimizer_rules = 'RuleA,RuleB'`
  bisects optimizer rules at session level;
  see `novarocks/sql/planner/src/optimizer/options.rs`. Use the `tests/sql/correctness/optimizer/` suite
  for plan-golden cases, and `-- @explain_contains=<substr>` /
  `-- @normalize_explain_timing` in any sql-test case to assert plan-shape
  facts alongside the result golden.
- **Aggregate pushdown rule (OPT-1)**: see
  `novarocks/sql/planner/src/optimizer/rewrite/rules/aggregate_pushdown/`. Pushes
  `LogicalAggregate` past inner/outer joins toward leaves when NDV
  bucketing predicts a real row-count reduction. White-list functions
  are SUM/MIN/MAX/COUNT(col). Disable via
  `SET disable_optimizer_rules = 'AggregatePushdown'`. Plan-shape
  cases live under `tests/sql/correctness/optimizer/sql/aggregate_pushdown_*.sql`.
  The idempotency guard is `LogicalAggregateNode::already_pushed`
  (`novarocks/sql/planner/src/planner/logical/node.rs`) — other rules must preserve the
  flag when cloning.

---

## 10. Trino Reference Code Location

主要参照代码：`~/project/trino`。Rust 同行参照为 `~/project/databend` 与 `~/project/risingwave`，Velox 与 Impala
作为补充参照；StarRocks 仅用于识别历史遗留。设计取舍先对照这些系统的做法和平衡点，见第 3 节第 9 条。

---

## 11. Architecture Decision Records (ADR)

Durable design decisions, philosophies, and their honestly-recorded trade-offs live in
`docs/adr/` (index and authoring rules: `docs/adr/README.md`).
Before changing architecture-level behavior, check the index for the affected domain.
Any PR that embodies a new design decision or accepts a compromise must add or
supersede an ADR — use `$ops-capture` from the `workbench` plugin
(`.agents/skills/workbench/`, exposed directly to Codex and to Claude Code via the
`.claude/skills` → `.agents/skills` symlink). Its contract embeds the template,
numbering, supersede, and collision-renumbering rules. `docs/adr/README.md` remains
authoritative for this repository: where it and the skill contract disagree, the
README wins.

Before writing one, apply the scope test: an ADR records a **long-lived design in
the code**, not one fix's ruling. If the entry would lose its value once the
incident that prompted it is forgotten, it belongs in the knowledge base as a
case, not here. Case narrative — field quotes, logs, the investigation path,
wrong turns, which fix was chosen — stays out of the ADR body; the ADR reaches it
through `provenance` and `related` only.

---

## 12. Project Development Workflow and Knowledge Base

Before execution, follow [test governance](docs/guides/development/test-governance.md)
for the project approval Git snapshot, a new attempt location and retention.
Before cleanup or finish, verify the recorded evidence handoff and recoverability.
These conventions do not authorize push, PR, upload or automatic deletion.

For NovaRocks feature, architecture, roadmap, and refactor work, resolve the
project documentation root from memory. Use the newest directly applicable,
existing path; when memory has no usable project documentation path, use
`<repo-root>/docs/workbench`.

The documentation root holds two side-by-side halves: `workflow/` for staged
development artifacts (spec, plan, umbrella, archive) and `ops/` for the durable
engineering knowledge base (scenarios, cases, and — for projects without an
in-repo ADR directory — ADRs). Resolve the root itself, never either half; if a
memory entry points straight at `.../workflow`, take its parent.

Use the generic skills-only plugin under `.agents/skills/workbench/`:

- `workbench`: identify and route the current stage or knowledge operation;
- `dev-workflow-explain-technical-concept`: explain technical concepts and
  current mechanisms in Chinese from first principles, with one concrete
  running example and explicit concept/design/implementation/impact layers;
- `dev-workflow-discuss-design`: settle the problem and major design decisions,
  preferring mature industry solutions and bringing any stricter design to the
  user with its benefit and cost;
- `dev-workflow-write-spec`: write the accepted design into project docs;
- `dev-workflow-plan`: write and iterate the plan directly in project docs,
  then mark the persisted version approved after explicit user approval;
- `dev-workflow-review-spec-plan`: read-only, open-ended review of a spec,
  umbrella or plan's direction against mature industry practice and long-term
  architecture, performance, availability and extensibility; it challenges
  anything stricter or more elaborate than mature systems without a clear
  benefit, requires a stated basis for every hard limit, and allows no new
  vendor patches;
- `dev-workflow-execute`: create a goal and execute continuously through
  verification;
- `dev-workflow-finish`: publish and archive only when authorized;
- `ops-capture`: record a reproducible scenario, a first-hand debugging case, or
  an ADR, with its symptoms written both the way the field describes them and the
  way they appear in logs; for an ADR it first applies a scope test that keeps
  case narrative out of the record and makes the ruling produce named, reusable
  rules;
- `ops-lookup`: check our own records for whether a symptom has been hit before,
  and hand off to external-source search when it has not.
- `novarocks-aliyun-ecs-dev`: run only the Linux test points an approved plan
  explicitly lists, on a task-scoped temporary Aliyun ECS; every other
  verification point runs natively on the local macOS machine.

Codex discovers the project-local skill sources directly under `.agents/skills/`.

Knowledge operations are a side route available from every stage. `ops-lookup` is
read-only; `ops-capture` writes only knowledge entries. Neither changes spec, plan,
goal, or publication state.

Technical explanation is a read-only side route available from every stage. It
does not accept a design, approve a plan, authorize implementation, or modify
workflow state. Deliver the requested explanation before proposing a spec,
plan, code change, commit, push, or PR.

Do not skip the accepted-design and approved-plan gates. Sub-agents are allowed
in every stage when they provide useful parallel investigation, independent
verification, isolated implementation, or risk review. The main agent retains
ownership and verifies their results.

The bundle carries two contracts under
`.agents/skills/workbench/skills/workbench/references/`: `workflow-contract.md` is
the only development-workflow contract, and `ops-contract.md` is the only
knowledge-base contract. Do not depend on an external workflow document. The plan stage runs in the current editable mode and persists its
draft immediately; do not require Codex Plan mode. Produce a task DAG with hard
dependencies, parallel waves, non-overlapping file ownership, sub-agent
scheduling labels, independent validation, integration gates, and local commit
checkpoints. Explicit user approval promotes the persisted plan from `draft` to
`approved` before execution.

Plan 与 execute 按 §8.5 确定 Workspace 影响范围与 SQL/System 功能验证。计划作者写入版本 1 的
`novarocks-verification` JSON 块，包含功能 ID、`behavior` 或 `implementation` 及英文理由。没有产品功能时用
`features: []` 并填写 `workspace_evidence`。执行者把获批块复制为尝试目录中的 JSON 文件，按实际 diff 补
`inputs` 的容器说明。新增功能只追加并注明 `added_during_execution: true` 和理由，获批条目完整保留。
发布时将最终块放入 PR，核对获批条目和目标运行的冻结副本。最终组合记录写明实际完成的验证及尚无运行材料的联合全量。
已获批计划的明确必跑项仍须执行。格式与示例见 [测试治理](docs/guides/development/test-governance.md#功能声明发现与开发入口)。

A plan task that adds Rust tests also states their placement: which existing
subject file it extends, or why a new file is needed, following
[test placement in plans](docs/guides/development/rust-test-organization.md#plan-中的测试落点).
When the task changes legacy tests, the plan also lists which tests it migrates
or deletes and, for each protected property, which test takes it over or which
retirement ends it.

Once execution starts, routine implementation difficulties are not reasons to
stop; pause only for the major decision conditions defined by
`dev-workflow-execute`. On a task-local development branch, checkpoint commits
are allowed after a coherent plan section completes or before risky changes.
The execute stage must never push or open a PR; those actions require explicit
authorization in `dev-workflow-finish`.

### 当前测试资产与维护频率

当前阶段只维护功能与数据正确性；不新增或维护吞吐、延迟分位数、RSS 比较门及持续测量协议。历史报告和 frozen receipt 仅是来源证据，不能成为新采集准入。一次性研究保存在仓库外独占尝试目录；晋升资产前先确定性质、最低充分 owner、独立 oracle、输入和真实退出。先承接性质再删除旧载体。

Workspace 以原生 Cargo/package/rdeps 与具名 stage 声明做影响选择，SQL/System 以原生 `--list-declarations` 和功能声明选择。
README 的 SQL 表由原生声明生成。相关 Rust owner/helper/input 改动沿既有单测链路。结果慢端/并发与 range/delete/planning/DOP 显式功能组
由领域维护者每周手工运行，相关 owner/fixture 改动必跑。三套 SSB/TPC correctness 保持每周手工完整轮次及显式执行。
选择、相容批次、证据的改动用 TPC-H `q2` 验证混合批次。若改动触及 READY 解析、publication/ETag、物理 warehouse/fixture 或
原输入绑定作者，用对应 READY 配置完整执行 SSB、TPC-H、TPC-DS，保留各套原生结果和清理。MV/OPTIMIZE 沿既有 suite。
周期调度与共享证据服务尚未交付，G7a/G7b 已取消。详见 [测试治理](docs/guides/development/test-governance.md)。

FE preparation 只保留带独立 secret 鉴权的 `/statement/{arm,peek,drain}` 功能观测；运行级 `/arm`、`/drain` 与专用计时钩子退出。内部 statement 观测由实际开发 cfg 编入，还需本次实际角色会话的独立观察授权；普通产品没有该内部路由。

### 主测试产物与有限授权

实际 `debug_assertions` 决定 `novarocks_dev_controls`，标准 dev 编入控制能力、标准 release 排除。
编入能力不授予任何动作：普通及有限控制场景使用同一个显式主 Server，授权仍绑定本次角色会话和准确动作。
SQL 仅传 `NOVAROCKS_BIN`，System 传 `--binary`；缺能力或授权明确失败，不能跳过断言或回退旧程序。

[规范开发入口](tools/ci/dev-test.sh) 与 CI 共用 workspace/tests/bins/dev 主图和 worktree target；
一次联合准备从真实 Cargo JSON 绑定程序与测试二进制路径，并保留各程序的实际自报。
Server CLI 保留 `novarocks-server`，SQL CLI 保留原 manifest/package；System CLI 为
`novarocks-system-test-cli`，原 `novarocks-system-test-runner` 为库。来源仅薄入口冻结，库不监听 Git。
不要用源码 HEAD、路径、identity 或 runner profile 代替实际 FE/BE 自报。

默认功能 CI 使用原生 `--list-default` 场景集。开发与完整验证都从同一个显式 Server 启动
各角色及其后继。显式和暂停场景由原生声明列举，选择和保留规则见
[测试治理](docs/guides/development/test-governance.md#构建选择与控制授权)。
HMS/MySQL 私有完整矩阵缺输入仍记 `NOT_RUN`，局部单测不替代原输入与真实退出。

RWM-10c 承接 LNP-3A/LNP-3D、MV storage-contract 与 System 中非聚合冷恢复、配置/paused、Unknown、
迟到效果和管理接续的性质。RWM-10d 拥有剩余的运维声明与明确重建入口，以及旧 CALL/directive 的退役。
7B4 承接 SUM/COUNT、聚合状态和聚合冷恢复。7B5 承接 V/S 身份、发现/CREATE/DROP、路由与
materialized S/fallback。7B11 承接文档格式、独立图与 shared-document-revisions。
唯一产品 owner 在替代保护实际通过后逐项退役旧载体。G2 的授权限于原 MV Accelerator family。
