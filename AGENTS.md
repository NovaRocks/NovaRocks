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
  subset against the exact local definitions before Connector I/O. Each role
  owns its own REST and storage credentials. The FE memory catalog store is
  available only in development builds. See
  [ADR-0292](docs/adr/ADR-0292-install-catalogs-and-credentials-per-native-role.md).

- **Sealed external connectors**
  - Server sealed manifest 注册 Hive、Iceberg、MySQL 和 Paimon。Iceberg 保持既有读写能力。
  - Iceberg 的 HMS 目录与 Hive 共用只读协议，各自安装客户端。Iceberg 在 `catalog/hive.rs` 判型并在 `catalog/pointer.rs` 沿原请求打开元数据，见 ADR-0487。
  - 读表时由 Hive 与 Iceberg HMS 各自决定下一跳，默认关闭。FE 在 `novarocks/catalog/service/src/query_materializer/redirection.rs` 按语句解析。保留完整来源名，终点解释后缀、版本和访问列。见 ADR-0488。
  - Hive 的文件规则由 FE 按目录句柄加载。列清单在来源筛表、按目标过滤列，输出保留来源。只有已绑定的元数据关系可以在目录层继承基表的三项列权限。见 `novarocks/security/access-control-rules/src/manager.rs` 和 ADR-0489。
  - Hive 投影分区按同一扫描的压缩域和时间边界生成原名，恢复模板位置后走常规文件授权。见 `novarocks/connector/hive/src/read/partition/projection.rs` 和 ADR-0491。
  - Hive 的普通目录和 Symlink 目标在 `novarocks/connector/hive/src/read/splits/` 按实际父目录筛选。S3 归档属性来自同一页对象响应。清单按行保留重复引用，见 ADR-0492。
  - Hive 按候选分区名分批请求详情，按单项取出计扫描上限。等待和关闭沿用 SplitSupply。并发目录游标受扫描与目录实例两个范围的限制，见 ADR-0493。
  - Hive 在 `novarocks/connector/hive/src/read/splits/` 按文件描述限制队列，借出后按 Parquet 上限切段。调度权重按通用大小计算，Worker 实际取走后释放，见 ADR-0494。
  - FE 在逻辑改写后按扫描取得 Hive 分区选择。完整清单可确认分区域，延迟来源按压缩域从头重放。强制过滤检查最终扫描，装载上限按取出的分区详情计数，见 `novarocks/connector/hive/src/read/partition/selection.rs` 与 ADR-0490。
  - Hive 的 HMS 原始观察由 `novarocks/connector/hive/src/cache.rs` 按请求作用域和 FE 安装实例分别保管。分区按有序原始值区分，统计按列补取，失效只断开原共享条目，见 ADR-0498。
  - Hive 文件清单在 `novarocks/connector/hive/src/read/splits/cache.rs` 按表和原始位置保留完整结果。`sql/catalog_call.rs` 按当前绑定选择过程签名，`novarocks/connector/hive/src/cache/flush.rs` 先按名清分区，再按值定位文件。见 ADR-0499。
  - `novarocks/catalog/service/src/command/show_create.rs` 按表转发终点或点名库授权，`novarocks/connector/hive/src/declaration.rs` 解释 Hive 展示属性。建表与建库展示各返回一列，见 ADR-0501。
  - `optimize_metadata_queries` 默认关闭。逻辑阶段在 `novarocks/sql/planner/src/compiler/completion_driver/relations/metadata.rs` 识别可用完整分区值替代的扫描，Hive 从本次选择返回键值组合。空分区可能影响结果，见 ADR-0502。
  - Hive 的动态过滤只在 FE 首批前等待。Worker 在 `novarocks/execution/worker/src/connector_scan_source/dynamic_filter.rs` 读取该扫描已经完成的成员集合，Hive 在 `read/pages/dynamic.rs` 检查分区常量并给已绑定的物理叶传递安全范围，见 ADR-0503。
  - Hive 的隐藏列和元数据表见 ADR-0500。终点定义与授权来源在 `novarocks/connector/hive/src/discovery.rs` 一同绑定，`read/metadata.rs` 枚举分区名和属性，`read/splits.rs` 在取得目标路径后筛选文件。
  - Hive 静态目录由 FE 按本地 HMS 配置发现库、表和列。固定 HMS 身份不改变 SQL 用户权限。普通 Parquet 表由 FE 默认列举顶层文件，BE 以本地身份按范围读，行组归属取首个物理列块的有效起点。分区按 HMS 原名取详情，按各自的真实位置与格式读取，按实际行数补入分区常量。标量演进的分区来源由 `read/partition/mapping.rs` 确定，文件转换在 `read/scalar/`，时间解释在 `read/temporal.rs`。INT96 和其他叶共用 `novarocks/storage/fs/src/physical_reader/parquet/leaves.rs` 的行组游标，见 ADR-0496。ROW 子字段需求从 `novarocks/sql/planner/src/compiler/completion_driver/row_paths.rs` 经原列分配传递。Hive 由 `columns/nested.rs` 解释嵌套声明，`read/nested.rs` 逐文件绑定物理叶，`read/nested/levels.rs` 恢复父值和集合，见 ADR-0497。Hive 不开放写入。见 `novarocks/connector/hive/src/{discovery,columns,read}.rs`、`read/{partition,splits,pages}.rs` 和 ADR-0484 至 ADR-0486。
  - Iceberg REST 由 `novarocks/connector/iceberg/src/catalog/rest/names.rs` 按身份解析远端名称。
    `catalog_control/catalog_mutation/rest_handoff.rs` 准备原生改名和注册，注销与普通删表共用删除路径，仅后者请求服务清理。
    重试保留原发布证据，见 [ADR-0475](docs/adr/ADR-0475-resolve-rest-names-and-publish-native-table-transfers.md)。
  - 可选关系下推分两轮处理。逻辑改写后处理单输入，成本搜索后沿获选连接树处理完整操作。编译器只保留位置引用，FE 冻结最终读取，见 ADR-0460。
  - MySQL 使用角色本地静态目录。FE 按原语句解释元数据，BE 按冻结的关系和首批动态条件以单个 Split 流式读取。MySQL 方言与实时估计见 `novarocks/connector/mysql/src/{read/push,metadata/estimates}.rs`，目录表函数和过程经入口授权后可执行原生 SQL。默认 INSERT 和 CTAS 由 BE 批量写共享暂存表，FE 按成功标识导入。默认 CTAS 提前公开正式表，失败补偿可能删除其他会话写入的数据。精确修改可由 FE 单次执行。开启按键修改后，BE 用原主键执行变更，写入效果通过 Task 状态独立上报。查询凭据随原语句按目录选取，仅通过有认证的 TLS 通道交给实际节点。见 ADR-0458、ADR-0459、ADR-0463、ADR-0464、ADR-0465、ADR-0468。
  - Paimon 通过静态 S3 Filesystem Catalog 和受控 FileIO 提供异步元数据。
    未安装存储的投影与数据扫描仍拒绝。同步编译只使用已捕获定义。
    paimon-rust 与 Mosaic 的临时来源和退出要求见 ADR-0483。
  - StarRocks is retired. Its source remains for reference. The server
    registers no StarRocks connector or read capability.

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
   In `coordinator`, `CoordinatorNodeManager` owns a rebuildable in-memory address
   registry. Workers announce their Control address via authenticated
   `discovery.uri` HTTP requests. The coordinator pulls exact process and
   catalog facts before granting placement. The registry is keyed by Control
   address and expires 30 seconds after the last accepted announcement.
   RPC listeners belong to workers.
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
   语句分派、操作排队、Connector 调用、可能写入与请求发送分别命名，阶段不能证明调用次数，见 [ADR-0331](docs/adr/ADR-0331-name-sends-by-observed-facts.md)。
   节点执行、连接器和算子命名见 [ADR-0352](docs/adr/ADR-0352-name-node-execution-connector-bindings-and-operators.md)。
   Connector 指实现，Provider 标明具体能力。已绑定读写的目录名和版本从同一 CatalogHandle 读取。
   ConnectorSplitSource 面向引擎取批，ConnectorSplitEnumerator 在连接器内推进枚举。
   算子实例与工厂分别使用 Operator、OperatorFactory 后缀。
   [ADR-0216](docs/adr/ADR-0216-execution-vocabulary-participation-task-and-handles.md) 的 Task 与句柄规则继续有效。
   NodeExecution 指同一次查询执行在一个 Worker 进程上共享的协议状态和工作，QueryContext 只指查询资源上下文；Task 只指协议 task，
   plan fragment 与 commit fragment 保留。execution、worker、coordination 中的 driver
   只指 pipeline driver，调度单元为 DriverRunner。Lease 只用于限时、可续约的授予；
   Role 不用于义务；Handle 只用于惰性引用。必须消费的义务以 Obligation 结尾，没有 Drop 的类型也不例外，文档须说明是否受检。
   远端跟踪单独记录活动、结清证据与未知结果。测试消费的日志标记须先在
   `novarocks/observation/markers/src/lib.rs` 注册，生产方与 Rust 消费方共用常量。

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

10. **首次正式发布前的退役原则**
    NovaRocks 目前没有兼容自身历史版本的义务。退役功能时，在同一变更中清除专属接口、配置声明、旧类型、
    读写路径、生成物、测试指令、夹具和专属测试。旧输入走现行的未知参数、未知名称、格式或协议错误路径。
    不为识别旧名而注册它，不留迁移提示、回退实现或专门拒绝旧版本的分支。若删除后会静默接受错误输入，
    先补齐当前契约的通用校验，禁止猜测类型、忽略语义标记或改写用户数据。

    旧输入抽查和残留搜索只在退役时做一次，证据留在该次验证记录。长期测试只保护现行行为。混合用例保留
    真实的结果、权限、失败、重放和清理验证，不固化退役名单或历史报错。继续遵守外部格式与协议、当前
   持久数据和暂时停用能力的契约，保留必要的字段预留，已退役的编号不复用。确有跨版本需求时，先明确消费者、
    版本范围、迁移方式和退出条件，再决定兼容机制。见 Workbench `workflow-contract.md` §2.3、§8.4。

11. **在产生错误的地方修复，发现契约违反就地报错**
    设计和评审生产检查时先问，上游遵守契约时，下游还需要这项检查决定什么？保留正常执行所需的绑定、类型和
    权限检查，守住外部输入和协议边界。允许就地检查以防崩溃、越界、溢出或死循环。合法但罕见的输入以及
    资源不足、取消、并发失败仍按原契约处理。

    不为假想的内部 bug 建立成套拦截，即使拦截后只报错。例如规划器决定是否下推 TopN 时要核对排序键映射。
    不满足下推条件可以放弃优化。已生成的计划引用了不存在的列，就在绑定时直接报错，无须在执行前沿所有路径
    重新证明改写正确。发现契约违反时保留原因并沿原错误路径失败，不猜测修补，不伪装成优化未命中、资源不足
    或空结果。修复产生错误的代码，用针对性的回归验证结果。见 Workbench `workflow-contract.md` §2.1。

---

## 4. Key Code Index (Validated Against Current Repository)

### 4.1 Entrypoints and Services

- `novarocks-server/src/main.rs`
  Top-level command dispatch. The installed `bin/launcher` and `bin/novarocks` share one dispatcher.
  `run` and `start` prepare the role selected by the directory before startup side effects.
  The `all-in-one` test command prepares a pair of directories.
  Server application composition and role runners live in
  `novarocks/server/process/src/**` (`novarocks-server-process`); the root
  `novarocks-server` package owns the thin CLI; the application library owns
  process allocator installation.

- `novarocks/server/coordinator/src/**`
  组装 FE 的 SQL、目录、协调与各产品服务，连接 RPC、监听、指标并推进停机。
  `novarocks/query/statements/src/statement_workers.rs` 在规划前按要求的台数等待 Worker，一条语句最多等一次。
  `novarocks/query/statements/src/coordination/supervisor.rs` 监督语句后台工作，`novarocks/coordination/host/src/execution/original_exit.rs` 把执行失败交给原语句。
  `novarocks/server/coordinator/src/coordination/bindings.rs` 接入原 RPC、扫描、反馈、发布与清理服务。
  `novarocks/coordination/host/src/execution/` 负责每段执行的准备、登记和退出。共享监督根自身 panic 走进程停止入口。
  `novarocks/coordination/host/src/runtime/` 在 FE 协调运行时上为每段逻辑执行启动一个 Tokio 任务，
  受理后依次放置、安装和运行写者。放置与全部绑定是 `DispatchExecutor` 上的一个同步作业，共用一份 Worker 快照，
  见 [ADR-0392](docs/adr/ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md)。
  内层写者独占两个纯核心，外层监督保管同一份状态和作业。写者失效后，外层只为这一段执行收尾。
  `novarocks/coordination/host/src/diagnostics/collector.rs` 每段执行独立读取最终统计，写入查询详情和 EXPLAIN ANALYZE 快照，
  见 [ADR-0401](docs/adr/ADR-0401-collect-final-statistics-in-one-job-per-execution.md)。
  `novarocks/coordination/host/src/cluster_memory/manager.rs` 按成员版本更新样本，语句按原许可决定取消。
  排空时等未结算语句与首次终页交付。进入最终清理才停收执行，见 [ADR-0417](docs/adr/ADR-0417-separate-coordination-from-statements-and-worker-execution.md)。
  两个核心按显式时间和被动输入作决定，不持 Session 或资源。见 [ADR-0370](docs/adr/ADR-0370-run-each-logical-execution-with-one-writer.md)。
  Long-lived Catalog
  generation ownership remains in `novarocks/catalog/service/src/**`.
  开发目录在 `novarocks/catalog/service/src/service/development.rs` 物化一次再切换控制代，DROP 按锁内当前名字撤销。
  `QueryTableBindingStore` 按目录名核对同一句各轮的代次，已绑定的读者保留原代，见 [ADR-0412](docs/adr/ADR-0412-publish-development-catalogs-after-materialization.md)。
  FE 不开本地数据库。进程状态和湖上恢复见 [ADR-0343](docs/adr/ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md)。

- `novarocks/server/web-ui/src/{assets,login,session,access,routes}.rs`
  提供浏览器页面、界面登录与会话，业务处理器用 `QueryAccess` 取得本次请求的组和策略。
  `novarocks/server/process/src/deployment_config/web_ui.rs` 准备唯一的 `PreparedWebUi`，
  `novarocks/server/coordinator/src/server.rs::start_management_with_web_ui_business` 把它接到两个主监听。
  `novarocks/server/coordinator/src/server/web_ui.rs::monitor_routes` 提供首页统计、节点列表和版本三个接口，读取器后装，
  累计与活动语句在 `novarocks/query/statements/src/query_control/client_lifecycle/summary.rs` 的登记锁内一起读取。
  `novarocks/server/coordinator/src/server/web_ui/query.rs` 提供查询列表、详情和终止，数据来自登记时冻结的会话、检查后公开的引用
  和原语句用量，见 [ADR-0465](docs/adr/ADR-0465-describe-client-queries-from-facts-fixed-on-the-original-statement.md)。
  `novarocks/server/coordinator/src/server/web_ui/node.rs` 在打开节点页时用 `GetNodeStatus` 读取一次，内存池取现有样本并按查询权限过滤，见 [ADR-0466](docs/adr/ADR-0466-read-node-details-on-demand-and-name-process-memory-as-heap.md)。
  `web_ui/stage.rs` 用同一次读数投影当前输出图，计划图在获准读取时才由 `novarocks/sql/planner/src/explain/distributed_json/display.rs` 渲染。
  `web_ui/task.rs` 核对查询权限与节点后，用 `GetTaskInfo` 向原 Worker 进程读一次。Worker 在 `novarocks/coordination/worker/src/coordination/task_info.rs`
  按 `task.info.max-age` 单独保留公开明细。流水线号与两种保留期见 [ADR-0471](docs/adr/ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md)。
  公开阶段号从计划的根片段起编，根为 0，由 `novarocks/sql/planner/src/explain/distributed_json/identity.rs::FragmentNumbers` 给出，见 [ADR-0476](docs/adr/ADR-0476-number-public-stages-from-the-root-of-the-plan.md)。
  安装根有 `web-ui/` 时 FE 启用界面，`infoUri` 随之指向页面，原生详情始终在 `/v1/query/{id}`。见 [ADR-0432](docs/adr/ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md)。

- `novarocks/server/http-security/src/auth.rs` 的 `RoleAuthentication` 认证请求并从 `GroupSource` 取组。
  `ldap/directory.rs` 为登录和取组实现同一套目录连接规则，`ldap/groups.rs` 决定哪些目录失败算没有组，
  `outbound.rs::directory_tls` 读取目录证书。见 [ADR-0468](docs/adr/ADR-0468-look-up-ldap-groups-under-shared-directory-rules.md)。

- `novarocks/server/process/src/roles/{coordinator,worker}.rs` 与 `supervisor/final_stop.rs`
  分别推进角色排空并独立监督最终截止点。FE 的 HTTP、产品服务与执行任务共用剩余清理时间。
  BE 先等待尚未分离的本地工作，再关闭监听和清退协议记录。运行期共享损坏走
  `novarocks/failure/process-stop/src/lib.rs`。远程下线先由 `novarocks/coordination/worker/src/drain.rs` 公布 `ShuttingDown`，
  `roles/worker/graceful_shutdown.rs` 等本地工作退出后才请求同一停机，等待期间继续接收已放置的工作，
  见 [ADR-0381](docs/adr/ADR-0381-announce-worker-shutdown-before-draining.md)。停机期限参见 [ADR-0340](docs/adr/ADR-0340-query-failure-isolation-and-bounded-waits.md)。

- `novarocks/coordination/worker/src/**` 保管 Task 和 NodeExecution 的接管、重放、读授权与退出。
  `novarocks/execution/worker/src/**` 安装共享材料，编译并绑定 Task，向注入的对等端口发送。
  `novarocks/rpc/worker/src/**` 按 `novarocks/rpc/codec/src/rpc.rs::RPC_METHODS` 分配
  WorkerService 的 Control 和 Data 路由，处理对等收发与 Root 专用响应。
  `novarocks/rpc/coordinator/src/**` 持有 FE 单次远端调用和连接代次。
  `novarocks/rpc/transport` 统一生成 Tonic 接口，`novarocks/server/node-management`
  提供两侧管理 HTTP 和停机报告。BE 在 `novarocks/server/worker/src/worker_application.rs`
  组装同一 Worker、执行宿主与监听器。见 [ADR-0353](docs/adr/ADR-0353-separate-worker-rpc-from-role-policy-and-execution.md)。

- `novarocks/execution/kernel/src/**` and `novarocks/execution/types/src/**`
  Carrier-neutral execution, query lifecycle contracts, and runtime
  kernels shared by FE and BE application owners. `execution-types` owns the
  identities and contracts both roles must agree on; `execution` owns the
  runtime that runs under them.

- `novarocks/coordination/runtime/src/**` 提供角色协调运行时和独占的 JobScope。
  `novarocks/resource/api/src/stop.rs` 传播停止。FE 的 `novarocks/coordination/host/src/topology/membership.rs` 单写成员状态，
  `novarocks/rpc/coordinator/src/data_runtime/dial.rs` 按池槽登记独立限时首拨，
  `transport/dial.rs` 按用途选择运行时，FE 的 DialOwner 收取原作业。
  生命周期控制和长订阅的调用与连接驱动在协调运行时，普通发送、短观察和 Root 数据在数据运行时。
  FE 写者在交出发送作业前把创建头派发和选定的关闭操作记入
  `novarocks/coordination/host/src/closing/roster.rs`。写者失效时，
  `novarocks/coordination/host/src/runtime/supervision/takeover.rs` 按节点接续关闭，保留原操作号和已生效的较早期限。
  语句先到期时，`QueryReaper` 接手等待，关闭重试仍在协调运行时上推进。
  见 [ADR-0360](docs/adr/ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md)。
  BE 的 `worker_announce.rs` 逐目的地监督公告。查询回收的轮询和析构仍在原数据运行时。
  进程按各角色剩余期限保管两类运行时，见 [ADR-0355](docs/adr/ADR-0355-supervise-role-coordination-separately-from-query-execution.md)。

- `novarocks/coordination/types/src/**`
  共享 FE 的准确身份、时间、被动消息和失败事实，不引入 Tokio、Session、领域载荷或资源管理。
  `novarocks/coordination/logical-execution/src/` 决定单次启动、失败、可见性、计算就绪与结论。
  `novarocks/coordination/attempt/src/` 推进 Task 与 NodeExecution 协议。`RemoteTask` 保管创建、更新、撤回与取消，
  `RemoteNodeExecution` 保管创建头与关闭操作。`remote_operation.rs` 分开记录在途发送和重试条件。
  `core/turn.rs` 先传播本轮需求变化，再处理发送计时器。上游是否还被需要只看边上的关闭记录，先于失联裁决和发送计时，
  见 [ADR-0389](docs/adr/ADR-0389-derive-upstream-demand-from-edge-closures.md)。每次发送逐项回报一次，停发后仍收取在途回报。
  `execution/split.rs` 每批只向 Split 调度报告一个最终结果。见 [ADR-0379](docs/adr/ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md)。
  `novarocks/coordination/types/src/retry.rs` 是状态订阅与 Root 读取共用的错误窗口。
  写入与统计的完整性、发布和最终确认仍由各自的领域负责。
  见 [ADR-0198](docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) 和
  [ADR-0237](docs/adr/ADR-0237-pure-logical-execution-and-original-host-custody.md) 的纯核心分工。

- `novarocks/config/java-pattern/src/{compiler,replacement}.rs`
  用户映射、授权规则和资源组选择器共用的 Java 正则子集与替换文本。使用方在加载时用 `check_capture`
  核对每个引用，不直接依赖 `regex`。见 [ADR-0394](docs/adr/ADR-0394-match-java-patterns-within-a-checked-subset.md)。

- `novarocks/resource/file-resource-groups/src/lib.rs::FileConfiguration::parse`
  把 Trino 资源组 JSON 解释为不可变的组模板和有序选择器。`selection.rs` 按原请求选出首条匹配规则，
  按实际分段派生父路径，沿命中规则读取各级配置，不建组、不排队，见 [ADR-0418](docs/adr/ADR-0418-keep-resource-group-paths-and-template-bindings-together.md)。
  `novarocks/server/process/src/deployment_config/resource_groups.rs` 按
  [ADR-0395](docs/adr/ADR-0395-interpret-resource-group-files-as-trino-does.md) 标明错误来源。
  `prepare_file` 对所有模板检查能力，预览与启动共用。`SelectedFileGroup::configure` 仅在首次配置实际组时
  换算启用的限额和周期，出错时保留文件来源与字段，公开错误不含路径。缺少可选 properties 时使用默认组，文件模式由
  `FileManager` 实现准入库的 `ConfigurationManager`，见[文件资源组部署](docs/guides/zh/user-guide/administration/resources.md#启用文件资源组)。

### 4.2 SQL Frontend: Parse, Plan, Admit

- `novarocks/sql/planner/src/system_table.rs` 与 `novarocks/query/statements/src/system_tables/**`
  系统表纯声明、catalog 绑定、注册表、请求与类型化批快照契约。SQL 先完成名称/声明补全，
  再按所需列与保守键约束请求快照；普通 EXPLAIN 不获取快照。注册表不保管某句的 pin、IO 或 CPU。
  `system` 与各 catalog 的 `information_schema` 保持只读，见 ADR-0226。
  Iceberg 基表列定义在 `novarocks/connector/iceberg/src/table_definition.rs` 完整校验。
  只有 `novarocks/query/statements/src/system_tables/metadata_provider.rs::emit_observed`
  在两份列清单中按单表加载或列解释失败省略整表。直接查看定义保留原诊断，见 [ADR-0351](docs/adr/ADR-0351-isolate-iceberg-base-table-failures-in-column-listings.md)。

- Iceberg 元数据表的列和分区统计由 `novarocks/connector/iceberg/src/{typed_read/system_page_source,metadata_partitions_view}.rs` 提供。
  查询的分区过滤要求见 `novarocks/query/statements/src/connector_read_facts/negotiation.rs` 和
  `novarocks/connector/iceberg/src/typed_read/table_handle.rs`。每次扫描单独检查静态条件，
  元数据 DELETE 仍按存活清单判断，见 [ADR-0472](docs/adr/ADR-0472-bind-iceberg-audit-reads-and-validate-each-scan.md)。

- `novarocks/sql/parser/src/**`
  拥有 NovaRocks 唯一的 Trino SQL 词法、文法、带位置 AST 和 printer。
  生产语法采用 Trino 文法。AST、printer 与能力准入的分工见
  [ADR-0261](docs/adr/ADR-0261-trino-sql-without-syntax-extensions.md)。

- `novarocks/sql/planner/src/{analysis,analyzer,semantic}/**`
  Name and expression resolution, type rules and semantic validation.
  关系取得别名后，该别名是该关系在当前查询层的唯一限定名。
  SQL 分析器以类型化错误报告未支持的查询构造。
  `analyzer/row_projection.rs` 按查询层绑定关系和 ROW 展开，保留语句身份下的可见列与字段序号。
  `planner/logical/build/window.rs` 在窗口和聚合之后共享同一展开项的计算，见 [ADR-0465](docs/adr/ADR-0465-bind-row-expansion-by-source-and-ordinal.md)。

- `novarocks/sql/planner/src/analyzer/access_columns.rs::AccessColumns::enter_view`
  在进入普通视图前记录输出列访问，进入定义时更新 `CheckContext` 的身份和受托要求。
  `novarocks/query/statements/src/preparation/access_checks.rs::complete_view_owners`
  经 `novarocks/query/statements/src/admitted_query_context.rs::ViewOwners::resolve` 按语句取得所有者当前组，
  同名读者也沿此路径。表函数参数与 `check_access_record` 共用检查身份，普通表达式沿用读者。
  见 [ADR-0369](docs/adr/ADR-0369-authorize-view-bodies-in-their-execution-context.md)。
  物化视图的刷新分析入口是 `novarocks/maintenance/mv/src/execution/refresh_preparation/pure_reader.rs`
  的 `capture_visible_refresh_analysis`。每轮分析从执行用户及其提交时的组开始逐层检查，
  见 [ADR-0407](docs/adr/ADR-0407-authorize-materialized-view-refreshes-as-the-caller.md)。
  存储结果可用时的查询只检查读者，见 [ADR-0398](docs/adr/ADR-0398-compute-materialized-views-as-their-owners.md)。

- `novarocks/sql/planner/src/compiler/completion_driver/statistics_demand.rs` 在优化前沿逻辑输入识别统计需求。
  整表观察按绑定共享。Hive 在 `relations/partitions.rs` 按改写后的扫描请求估计，
  `novarocks/connector/hive/src/read/statistics.rs` 从已选分区读取样本，估算结果按同一次扫描的 StatsRef 进入搜索。
  `optimizer/statistics_demand.rs` 用规则的必要条件识别选择，沿输入及 CTE 引用追溯。
  无其他选择的普通投影可直接优化，未请求的指标和内部成本占位不得显示为已知统计。
  显式估算和写入按各自用途取证，见 [ADR-0425](docs/adr/ADR-0425-request-planning-statistics-by-bound-input.md)。

- `novarocks/catalog/service/src/completion_facts/policies.rs` 获取每次关系引用的策略。
  `novarocks/sql/planner/src/analyzer/policy.rs` 绑定原始行、过滤和掩码投影，并在 INSERT 赋值后加入逐行断言。
  DELETE 命中过滤时先走行级路径。受影响的发布不参加透明改写，聚合刷新同时核对 S 与 T。
  见 [ADR-0420](docs/adr/ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md)。

- `novarocks/sql/planner/src/analyzer/nearest.rs` 绑定候选作用域、方向比较和提升前的排序键。
  `planner/logical/build/nearest.rs` 在连接前给左行赋 UUID，连接后按该键分区取首行。
  候选侧子查询的补空与过滤见 [ADR-0487](docs/adr/ADR-0487-rank-nearest-candidates-by-left-occurrence.md)。

- `novarocks/sql/planner/src/analyzer/subquery.rs` 在原作用域绑定每次子查询。
  `planner/logical/build/subquery/placement.rs` 按消费位置放置，`decorrelation/consumer.rs` 与 LATERAL 共享去相关。
  `optimizer/rewrite/rules/subquery/consumers.rs` 在可选优化之前确定过滤比较。相关标记和空值感知反连接的
  `partition_keys()` 只返回相关分区键。见 [ADR-0473](docs/adr/ADR-0473-plan-subqueries-at-their-consuming-relation.md)。
  `planner/logical/build/read_columns.rs` 判断哪些输出有人读，没人读的子查询不进入计划，见 [ADR-0478](docs/adr/ADR-0478-plan-only-subqueries-whose-results-are-read.md)。

- `novarocks/sql/planner/src/optimizer/**`
  Logical/physical optimization: `rewrite/rules/**` and `cascades_rules/**` for
  rules, `cost.rs` and `estimate/**` for cost and statistics, `options.rs` for
  session-level rule disabling.
  哈希连接先由 `search/distribution.rs` 按逻辑输入组对决定可用分布。自动广播用有据大小，
  `cost.rs` 按估算大小给 Exchange 计传输、给 Join 计构建副本，见 [ADR-0377](docs/adr/ADR-0377-qualify-broadcast-by-grounded-build-size.md)。
  `join_graph.rs` 决定连接条件连通哪些输入、在哪一次连接执行。`rewrite/rules/eliminate_cross_joins.rs`
  与 `join_reorder.rs` 都从它取条件，后者在 Memo 中登记每个连通子集的全部切分并固定估算。
  两者由会话属性 `join_reordering_strategy` 选择，见 [ADR-0386](docs/adr/ADR-0386-enumerate-connected-join-splits-in-the-memo.md)。
  两者都用 `join_projection.rs` 穿过内连接之间的投影，计算列放到所读的输入上。`region.rs` 为同一个根
  另留一种以投影为边界的划分，见 [ADR-0393](docs/adr/ADR-0393-reorder-joins-through-projections-in-two-partitions.md)。
  `rewrite/rules/single_distinct_aggregation_to_group_by.rs` 在列裁剪后按共享实参去重，上层按原参数位置绑定普通聚合，
  见 [ADR-0495](docs/adr/ADR-0495-group-shared-distinct-inputs-before-ordinary-aggregation.md)。

- `novarocks/sql/planner/src/planner/**`
  Builds logical plans, materializes optimizer output into planner physical IR,
  and plans distributed fragment topology (`logical/`, `physical/`,
  `distributed/`, `pipeline/`, `runtime_filter/`).

- `novarocks/query/statements/src/sql.rs`, `novarocks/query/statements/src/sql/**`
  `sql/trino_admission.rs::admit_trino_statement` 准入 Trino 语句 AST 并把类型化 DDL/DML 交给对应作者。
  文法错误返回 `SYNTAX_ERROR`，已解析但未支持的能力由对应消费层返回 `NOT_SUPPORTED`。

- `novarocks/sql/planner/src/compiler/completion/period.rs` 区分原时间请求与求值后的目录选择。
  `novarocks/connector/types/src/read_reference_facts.rs::snapshot_at_time` 按日志原序取最大可用毫秒的第一项。
  写入来源在 `novarocks/query/table-write/src/planning.rs::bind_dml_source` 先取表函数描述，再恢复普通关系参数。
  见 [ADR-0471](docs/adr/ADR-0471-bind-historical-reads-and-change-windows-before-write-analysis.md)。

- `novarocks/query/table-write/src/execution/**`
  DML flows — `insert.rs`, `delete/**`, `mutation.rs` / `mutation_flow.rs`,
  `truncate.rs`, `add_files.rs`, `ctas.rs` / `iceberg_ctas.rs`,
  `iceberg_writer.rs` (INSERT INTO).
  主分支 DELETE 由 `delete/absorption.rs::select_delete_path` 复用原读观察和 Connector 吸收证明，
  在原 Root 选择空结果、元数据提交或行级执行。`novarocks/query/table-write/src/actions/delete_action/choice.rs` 仅在行级分支等待 BE。
  `novarocks/query/table-write/src/actions/delete_action/metadata_commit.rs` 沿原数据变更会话消费实际发布快照的计数并核对一次未知结果。
  见 [ADR-0260](docs/adr/ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md)。

- `novarocks/query/statements/src/service/statement_session/statement_action.rs`、
  `novarocks/query/statements/src/service/read_action.rs` 和 `novarocks/query/table-write/src/actions/{write_action,mutation_action,ctas_action}.rs`
  当前 governed 语句接缝：普通 Read 保留 Client 窗口与流式 handle；Internal 写入由稳定 Action
  编排 prepare、计算、publication 和必要 finalize。共享阶段/计算在 `novarocks/query/statements/src/statement_computation.rs`，
  共享 publication 在 `novarocks/query/table-write/src/statement_publication.rs`。计算就绪、必要业务就绪与真实退出分别取证；
  成功和失败路径保留累计外部效果，seal/NoOp 不冒充最终 CREATE 或真实提交。
  命令完成经 Query Application 的 `StatementCommandCompletion` / `GovernedCompletionStatementResult`
  保留原领域的 Counted/NoCount；Query Application 从原 AST 冻结静态完成形状，Trino 只投影
  `columns`、`data`、`updateType` 与 `updateCount`。普通/MOR 取同 Session 完整冻结的 Root
  计数，CTAS 等取最终 CREATE；无真实计数时为 NULL，不能填零。
  计数行发布且业务完成后即可归还许可。客户端继续请求终页取得统计，重放不改变原结论。见 ADR-0217、ADR-0335。
  Iceberg 的根记录由 `novarocks/query/table-write/src/write_result.rs` 组装，
  `novarocks/query/table-write/src/write_session/computation.rs` 在原 CPU 范围内逐记录
  解码并交给 Connector。完整写集仍须通过根 EOF、参与方成功与取消/期限检查才交给原发布方。
  Connector 持有计量的紧凑条目并在原 operation 中滚动写出 manifest。CTAS 的有界回执与进程内附件
  一起交给原建表发布，附件保留紧凑条目和准确计数。见
  [ADR-0262](docs/adr/ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md)。

- `novarocks/query/statistics/src/{application,attempt_executor,service,read,publication}.rs`
  ANALYZE 在原语句的 Internal Root、冻结会话设置与 query permit 下完成 capture、计算与发布，
  首次 capture 的完整 binding 原样交给 attempt；没有后台 job、串行 worker 或 permit 移交。
  计算沿共享 `statement_computation.rs`，Ready 在 payload 移交前保留原 statement retention；
  publication 与 residual 继续保管同原 Session，空表无统计产物时不发布 Puffin。
  ANALYZE 按要求清单的原序号交付。写入共用聚合通道时，每个目标按本目标的有序列表选取最终列，
  Root 记录携带目标和目标内序号。FE 从原清单恢复产物身份，见
  [ADR-0372](docs/adr/ADR-0372-deliver-statistics-in-manifest-order.md)。
  选列按语句解析到的表定义，行来自锁定的快照，两个编号由 `StatisticsReadVersion` 一起传递，见
  [ADR-0477](docs/adr/ADR-0477-keep-column-statistics-through-schema-changes.md)。
  scoped CPU 作者在 `novarocks/query/statistics/src/decoded.rs`，准备访问保管在
  `novarocks/query/statistics/src/collection/preparation.rs`。普通业务拒绝、actual quiescence 与 raw health 分别保留，
  不能用其中一项代替另一项；这些源码入口不证明整族或分布式验收完成。

- `novarocks/query/trino-http/src/request/resource_estimate.rs` 在 POST 登记前解码估计。
  `novarocks/query/statements/src/service/statement_session/trino_statement.rs::execute_trino_one_statement` 准备后按原身份、
  完整正文和有效类别选组。顶层查询属性整批生效后申请名额。只有需要入队且有等待位时才要求正优先级。
  默认组仍按 FIFO，见 [ADR-0410](docs/adr/ADR-0410-select-statement-groups-before-applying-session-overrides.md)。

- `novarocks/execution/kernel/src/runtime/task_measurements.rs` 计 Driver 处理、退出步和写者轮询的线程 CPU。
  `novarocks/coordination/worker/src/coordination/statistics.rs` 在接纳普通样本与封存时取数，实际停止另读原计量源。
  FE 的 `novarocks/coordination/host/src/protocol_facts.rs` 按冻结 Task 槽补差，`novarocks/query/statement-context/src/statement_usage.rs`
  独立于可选详情提供原语句 CPU 毫秒和物理输入字节。见 [ADR-0416](docs/adr/ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)。
  同一份计量还保管 Driver、内存和完全阻塞的判断。语句状态由
  `novarocks/query/statements/src/query_control/client_lifecycle.rs` 的 `StatementProgress` 按已发生的事件得出，
  系统表、详情和新分页都从这里读，见 [ADR-0452](docs/adr/ADR-0452-report-statement-progress-and-usage-from-the-original-statement.md)。

- `novarocks/query/statements/src/session_control.rs::queue_original_query` 提交原语句的选择。
  `novarocks/query/admission/src/admission.rs::StatementPlace::submit` 正式接收时发布分段路径。
  默认 `global` 与文件组共用 `admission/tree.rs` 的运行树，`Queue::resolve` 按实际路径复用首次成功配置，
  `Queue::refresh` 沿路径更新计数和候选，`admission/policy.rs` 逐级选取。取消后实际出队才退等待位。
  会话命令、SQL kill_query 与普通读写都参与准入，获准后再查表和规划。子计算和发布沿用原许可。
  见 [ADR-0422](docs/adr/ADR-0422-admit-statements-through-hierarchical-resource-groups.md)。
  管理 PUT /v1/query/:id/killed 与 DELETE /v1/query/:id 按调用者和原 ID 找取消决定。
  `novarocks/query/trino-http/src/registry.rs::reconcile` 在原成功条件和完整行发布后结算，
  原数据页、终页、在途响应和实际退出分别观察。结果缓冲、快照、内部数据、重放和响应按真实引用计量。
  见 [ADR-0335](docs/adr/ADR-0335-admit-statements-once-and-release-on-consumption.md).

- `novarocks/query/admission/src/quota.rs::GroupUsage::restrictions` 计算有效并发与 CPU、物理扫描硬限命中项。
  直入与候选共用 `admission/tree.rs` 的 `Group::has_capacity`。在 `admission/refresh.rs` 中，
  `QueryAdmission::begin_quota_refresh` 先按整秒恢复并更新候选，`QuotaRefresh::finish` 锁外取数，
  回锁按原申请逐维补差并推进有等待者的根。`Queue::release` 只补归还者，退位后已耗量仍按时间恢复。
  `novarocks/server/coordinator/src/application/quota_refresh.rs` 每轮结束后等待 100 ms，
  `application.rs::workload_progress_has_failed` 分别检查刷新和期限作业。
  见 [ADR-0427](docs/adr/ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md)。
  文件模式还从 `application/quota_refresh/memory.rs` 取得连续成员最近成功的容量和执行余额。
  成员变化可提前唤醒。整轮替换后再授予，归还只扣原申请的当前余额。授权详情与组指标按 FE 进程区分，
  见 [ADR-0446](docs/adr/ADR-0446-apply-current-worker-memory-at-statement-admission.md)。

- `novarocks/query/statements/src/cancellation/decision.rs` 保存原代次的首因、期限和外部效果。
  `query_control.rs::cut_statement` 与 `session_control/statement_action/detached.rs` 核对原登记、代次和来源。
  `novarocks/query/statements/src/service/statement_session/command_task.rs` 由角色监督一次命令，调用者只等待结果。
  命令及正常残余按来源独立推进，排空检查全部登记，最后移除时通知等待者。
  清理截止按当前阶段复核，终局仍有清单时单独保管。见 [ADR-0406](docs/adr/ADR-0406-settle-http-results-on-the-original-statement-and-drive-commands-independently.md)。
  `novarocks/query/statement-context/src/deadlines.rs` 的 StatementService 保管语句决定与期限，准入和结果分别由
  `novarocks/query/admission` 与 `novarocks/query/results` 负责。FE 排空依次检查已领取未结算语句和
  HTTP 待首次交付终页，许可归零仍可能需要取页。见 ADR-0414。
  `query_reaper.rs` 接手原任务的等待、原来源或退出未决的原件。结算释放原语句许可，
  物理资源仍按真实退出归还。见 [ADR-0340](docs/adr/ADR-0340-query-failure-isolation-and-bounded-waits.md)。
  `cancellation/planning.rs::within_planning_limit` 为每段规划计时，新增规划流程要从原语句的取消视图进入。
  表达式不设层数和数量上限，递归处用 `recursive` 按需增长栈，见 [ADR-0390](docs/adr/ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md)。

- `novarocks/query/statements/src/cpu/bounded_worker.rs` 管理真实线程和队列。普通 Full 可取消等待。
  `novarocks/coordination/attempt/src/core/sends.rs` 将共享创建头随首次普通 Apply 发出。
  `effect.rs::requires_control_progress` 决定控制推进，Task 更新一次只做一种业务，撤回目的端经控制路径独立推进。
  普通发送在原期限内等连接就绪，按原参与发送历史中止。`novarocks/rpc/coordinator/src/data_runtime.rs`
  让长订阅轮流使用固定的 4 条连接，不限制每条连接的流数，短观察独立。订阅依源修订号续接，见
  ADR-0315、ADR-0328、ADR-0350 和 [ADR-0383](docs/adr/ADR-0383-keep-status-subscriptions-on-fixed-connections.md)。
  Worker 接管后按实际准备线程排队。停止通知与慢析构分离，Accepted 不代表安装。
  同版 Root 支持不依赖各角色本地容量相等。监听描述符耗尽后由原 TcpAcceptor 退避重试。

- `novarocks/maintenance/mv/src/refresh_strategy.rs` 共用刷新与解释的选择顺序。关闭增量强制全量，
  普通刷新先判断可接续的聚合状态。`freshness.rs` 区分点名默认无限宽限和透明改写默认精确新鲜。
  [ADR-0430](docs/adr/ADR-0430-choose-materialized-view-refreshes-from-current-inputs.md) 说明定义、策略和上游发布的核验。

- `novarocks/maintenance/mv/src/execution/refresh_preparation/io_gate/cost_evidence.rs`
  只在一次刷新成本比较内复用匹配的历史 From 准备结果和覆盖所需指标的统计。
  `refresh_cost.rs` 按各候选自己的绑定和版本登记体量，差集与精确切片使用各自范围。
  见 [ADR-0424](docs/adr/ADR-0424-share-cost-evidence-within-one-refresh-comparison.md)。

- `novarocks/maintenance/mv/src/actions/mv_action/expiry.rs` 在 REFRESH 确证数据或进度发布后，
  用原语句与原目录代际依次过期结果表和本句实际引用的状态表。刷新准备从同一份状态表观察取得绑定和证明。
  过期另取完整历史、核对原对象，未知时在原调用内核实。保留原发布和计数，按真实退出释放。
  经公开视图的手动过期另保护发布路径，普通表入口仍禁止直接维护私有表。见 [ADR-0421](docs/adr/ADR-0421-expire-owned-iceberg-snapshots-after-refresh.md)。

- `novarocks/maintenance/mv/src/actions/mv_maintenance_action.rs` 在原语句内按结果表、状态表顺序执行
  ALTER MATERIALIZED VIEW EXECUTE，汇总同名指标。`mv/domain/maintenance.rs` 确认当前归属并在每表操作前复核，
  Iceberg 保护结果发布路径并在孤儿扫描前核对相互引用。见 [ADR-0411](docs/adr/ADR-0411-maintain-owned-iceberg-storage-through-the-public-materialized-view.md)。

- `novarocks/maintenance/mv/src/actions/{mv_action,mv_read_action}.rs` 与
  `novarocks/maintenance/mv/src/service.rs`
  MV 的 CREATE、DROP、普通 ALTER、Refresh/Repartition 与 EXPLAIN 分别走原 Root 的
  控制、数据或只读 Action。FE 组装 `MvKeyedProductService`、改写索引与 Connector activation。
  `novarocks/maintenance/mv/src/service.rs` 的 `MvProductOperations` 保业务闸门，
  `novarocks/maintenance/mv/src/activity.rs` 按原在途语句保护私有表清理。
  `novarocks/maintenance/mv/src/rewrite_index.rs` 按基表反查公开名字。SQL 完成分析后请求一次，
  FE 在 `novarocks/maintenance/mv/src/domain/rewrite_prep.rs` 从当前准入分区取前 16 个名字，在原语句逐项回湖核验。
  `novarocks/maintenance/mv/src/reconciliation/` 在 FE 就绪后按目录串行发现公开名，
  常规轮、准入与失败补扫共用一个任务。`RewriteRound::publish` 核对实例后按名合并。
  后台按页读取，删除前请求完整清单。FE 先等对账退出再关闭 catalog。见 [ADR-0344](docs/adr/ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md)。
  点名读取、刷新、管理与清理均独立于索引。见 [ADR-0338](docs/adr/ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md)。
  同 FE 上的操作也按湖上条件竞争，原请求效果与写后重读分别结算。
  已验证范围、既有失败、能力限制与正式准入资格分别核对。

- `novarocks/scalar/types/src/canonical_fact.rs` 提供版本化事实的规范编码；
  `novarocks/connector/types/src/source_type.rs` 保留 Connector 的结构化源类型。
  `novarocks/maintenance/mv/src/domain/persistence/source_bindings.rs` 汇合原语句的
  SQL occurrence、视图依赖和 Connector 观察；Iceberg 在 `storage_inspector/storage_mapping.rs`
  沿实际读写作者签发目标映射。 `novarocks/maintenance/mv/src/persistence/keyed_documents.rs`
  核对 B 对 D/L/M 的完整引用，历史 P 使用自己的 B 解码源水位。见
  [ADR-0267](docs/adr/ADR-0267-mv-publishes-bound-source-and-storage-facts.md)。

- `novarocks/maintenance/mv/src/persistence/{resolution.rs,keyed_documents.rs}` 解析 S 的适用发布。
  只沿等价整理追溯 P 与标准记录，按原 B 解释历史。点名读取、改写、刷新和 EXPLAIN 共用资格。
  `novarocks/maintenance/mv/src/domain/refresh/{strategy.rs,decision.rs}` 负责选型与本句撤回核验。
  规划估算不改变执行限额。Iceberg 的 `commit/write_stack/control.rs` 在准入时分类固定头冲突，
  `commit/mv_send.rs` 保留原派发和完整覆盖的阶段证据。

- `novarocks/maintenance/mv/src/aggregate_refresh.rs`、
  `novarocks/maintenance/mv/src/actions/mv_action/step/aggregate.rs` 与
  `novarocks/connector/iceberg/src/document_storage/keyed/aggregate_state.rs` 分别负责聚合刷新决策、
  原语句内私有 T 写入与核实、T 的实际快照和等价证据。已对齐时从实际 T 头计算差量，
  T 领先或无法证明对齐时从本句确证的 T 完整覆盖 S。见 [ADR-0333](docs/adr/ADR-0333-verify-materialized-view-refreshes-within-the-statement.md)。

- `novarocks/catalog/service/src/statement.rs`
  Catalog, database and table DDL against the projected catalog.

- `novarocks/query/trino-http/src/**`
  Trino HTTP：`server.rs` 组合监听与 drain，`driver.rs` 投影原语句结果，
  `registry.rs` 从取行到不可变页发布连续持锁，按原语句首因结算。流和 StreamSettlement
  分开交接，`registry/observer.rs` 在条目过期后继续监督读者退出。见 ADR-0406。
  `body.rs` 保管实际响应写出，
  `error_mapping.rs` 编码 typed 错误。根结果只使用显式 TrinoJson 呈现事实；CountOnly 保留结束行数，
  InternalFacts 保留统计、写入提交和删除核验各自的格式。物理结果端口逐列核对结果域与逻辑类型。见 ADR-0203、ADR-0217、ADR-0325。

### 4.3 Compiled Package and BE Preparation

- `novarocks/server/process/src/{static_plan.rs,compiled_composition.rs}`
  Server 唯一组合 compiled package 解释器；FE/BE 共用冻结的 pure 目录与 codec 上限。
  `command.rs` 的 `--build-info` 输出 pure 摘要、封存定义数及确定排序的排除清单。
  没有解释器选择 CLI、candidate feature 或 v1 fallback。

- `novarocks/query/statements/src/preparation/physical_encoding.rs`
  从完成的 planner physical IR 经 `encode_completed_packages` 冻结 package。
  SQL 的精确结果声明、类型与函数准入快照必须随原始输入保留，不能从展示信息猜测。

- `novarocks/scalar/expression-types/src/{unit,builder}.rs`
  `BoundExprSet` 已冻结有序端口、局部定义、根、控制流、调用声明与静态请求；
  codec 用受检的中立 parts 构造单元。物理计划包在 PhysicalNode 信封承载单元，
  类型、常量和函数绑定由 package 共享。节点字段的根与端口由 `novarocks/execution/physical-plan/src/node_roots.rs` 核对。
  见 [ADR-0238](docs/adr/ADR-0238-self-contained-expression-units-and-explicit-environments.md)。

- `novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs` 在生成时确定
  TopN 与 LIMIT 阶段、逐调用的聚合中间列和已选过滤端点。SQL 改写负责分支映射、完整分组和 JSON 代表行。
  `novarocks/execution/physical-plan/src/validation/cuts.rs` 的 `FragmentCutDerivation` 在原图上借用边，
  按片段导出独立包的端口与全局绑定。修改生成器或独立片段验证前阅读
  [ADR-0353](docs/adr/ADR-0353-check-rewrite-semantics-at-plan-construction.md)。

- `novarocks/execution/plan-codec/src/physical_package_v2/**`
  package 编解码与验证；`frozen_limits.rs` 拥有生产编码/解码上限和常量策略。
  `physical_type_v2.rs` 与 `physical_expression_v2.rs` 拥有对应 frozen vocabulary。

- `idl/novarocks/{service.proto,execution_shared.proto,physical_package_v2.proto}`
  `CreateTaskRequest` 分开携带共享物理包与逐 Task 部署。接管与安装分别观察。
  `novarocks/execution/worker/src/worker_task_execution/catalog_authority.rs` 在 Provider I/O 前核对实际编译出的目录子集。
  `novarocks/coordination/host/src/runtime/writer/splits.rs` 持有分配状态，每个源同时最多一个作业。
  `novarocks/query/statements/src/preparation/scan_source.rs` 在作业里取批、量长度，关好源再交末批，见 [ADR-0399](docs/adr/ADR-0399-let-the-execution-writer-own-split-assignment.md)。
  `novarocks/coordination/host/src/split/scheduler.rs` 按未取走的权重选址，各目标独立投递与封口，见 [ADR-0390](docs/adr/ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md)。
  `novarocks/execution/kernel/src/connector/scan_queue.rs` 以入队前缀、封口和需求回答重放。
  `novarocks/coordination/attempt/src/port_projection.rs` 的 `worker_closure` 核对节点关闭回执。
  `core/closing.rs` 每节点只选一次 Release 或 Abort，`convergence.rs` 汇总证据。失效接续见 ADR-0360。
  `execution_shared.proto` 保留 RF 与类型共享消息的 `novarocks.plan` namespace；
  Rust `plan` 模块仍存在不代表存在 v1 decoder。

- `novarocks/rpc/codec/src/{creation.rs,resource_preflight.rs}` 与
  `novarocks/rpc/worker/src/{task_protocol.rs,static_package_admission.rs}`
  在 Task 接管之前约束载体资源，准确保留 replay/identity 与 Worker 的 charge 所有权。
  接管后的 package 语义解码和局部编译仍由 BE preparation 执行。

- `novarocks/execution/worker/src/worker_task_execution/{compiled_package.rs,execution_host.rs}`
  解码 package、验证 connector recipes，经 LocalCompiler 产生 `LocalProgram`；
  再绑定本 Task 的 scan、writer、exchange、sink 与 RF endpoints，准备 compiled pipeline。
  FE 在完整计划上核对 RF 端点与 Join 键，按 `RuntimeFilterBindingIndex` 统一编号，由 Join 分布推导
  等一个完整副本还是全部生产 Task。片段包只带本地端点和编号。Worker 核对原 Task 的实际部署，见
  [ADR-0371](docs/adr/ADR-0371-bind-runtime-filters-on-fragment-endpoints.md) 和
  [ADR-0391](docs/adr/ADR-0391-derive-runtime-filter-completion-from-join-distribution.md)。
  普通 Join 的 Driver 跨批收集完整分区。Worker 在 `runtime_filter/domain/session/membership.rs` 按分区和原 Task 锁外取并。
  广播副本只向远端交付可用产物。FE 首批等待与 Split 读取共用同一份投影，见 [ADR-0426](docs/adr/ADR-0426-collect-join-membership-by-task.md)。
  只有 FE 为可选过滤等待，且只等来源能用的列。BE 按批读取最新的完整结果。`novarocks/coordination/host/src/split/supply.rs`
  推进首等，并按 `phased` 推迟探测侧取 Split，见 [ADR-0481](docs/adr/ADR-0481-wait-for-runtime-filters-once-before-the-first-split.md)
  和 [ADR-0480](docs/adr/ADR-0480-order-scans-by-withholding-their-splits.md)。各扫描的等待由同目录 `split/observation.rs` 记录，供查询详情和 EXPLAIN ANALYZE 读取。
  每条广播成员通道只选一个本地生产 Task 向 FE 反馈。Worker 按通道保留，FE 按原 Task 整份读取和确认，见 [ADR-0415](docs/adr/ADR-0415-deliver-runtime-filter-feedback-by-original-task.md)。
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
  提供标量函数的登记、签名语言和 Trino 重载选择。族作者提供类型化行体或整批算法。
  `authoring/batch.rs` 从本次受检目录解析声明的函数依赖，向算法交付实际安装身份与绑定。
  `pure_catalogue.rs` 核对 ScalarV1 的真实安装，只有其他 ABI 携带独立支持版本。
  `collection-functions` 登记 ROW 与集合投影，`system-functions` 登记 sleep 与内部断言，
  `mv-functions` 登记隐藏维护标量。
  `novarocks/scalar/builtin-functions/src/lib.rs` 按函数包顺序组合 builtin。
  Server 继续封存实际受检安装。共享值语义和族实现的归属见
  [ADR-0322](docs/adr/ADR-0322-author-scalar-functions-through-one-registration.md)。

- `novarocks/scalar/functions/src/authoring/protocol.rs` 按作者顺序登记重载，派生键并保存变体。
  系统族贡献会话声明，名字诊断随语句目录传递。SQL 的 `analyzer/resolve_expr.rs` 在逻辑选型后
  检查普通调用的语法实参数，再分析排序键。控制调用与正则的按需求值协议在 Functions，
  正则匹配算法在字符串族。集合族提供高阶重载与 UNNEST，窗口族提供专用窗口。
  `aggregate-functions/src/registration.rs` 和 `mv-functions/src/aggregate.rs` 分别登记聚合与
  隐藏维护调用。函数依赖经原目录解析，优化与维护消费原绑定的聚合语义。
  共享状态操作见 `functions/src/aggregate_values/`。重载键只按原字节传递，见 ADR-0322、ADR-0285。

- `novarocks/scalar/value-arrays/src/hash_eq/key/order.rs` 负责排序键的类型化比较和编码。
  SQL 省略 NULL 位置时取 LAST。分区前缀可以继承已有排列和方向，组内顺序仍按原调用。
  `novarocks/sql/planner/src/planner/logical/build/window.rs` 按来源归组，优化器负责远端共置。
  `planner/physical/local_window.rs` 在 FE 按 Task 宽度选择本地交换、补排或独立编号。
  `novarocks/sql/planner/src/optimizer/window_order.rs` 让同层窗口共用最长的兼容次序，无有效分区键的窗口向输入要求全局流。
  `exec/operators/row_number.rs` 按完整分区键计数。见 [ADR-0431](docs/adr/ADR-0431-plan-window-partitions-and-local-order-before-binding.md)。
  `novarocks/sql/planner/src/optimizer/window_inputs.rs` 为存活组投影实参和帧端点。
  `novarocks/execution/kernel/src/exec/operators/compiled_window/lane.rs` 按行和物理调用推进，
  同目录 `history.rs` 保管分段历史，`../compiled_window_batch.rs` 在展开前选段。见 [ADR-0427](docs/adr/ADR-0427-advance-windows-by-row-and-frame-readiness.md)。
  有序窗口 DISTINCT 在 `novarocks/scalar/aggregate-functions/src/aggregate_window_adapter_tracked.rs` 按实参和保留的函数排序键一起选行，见 [ADR-0462](docs/adr/ADR-0462-include-retained-order-keys-in-window-distinct.md)。
  窗口 COUNT 与 COUNT_IF 的 DISTINCT 由 `novarocks/scalar/aggregate-functions/src/aggregate_count_window/distinct.rs`
  按当前帧维护。共享键写入在 `novarocks/scalar/functions/src/aggregate_distinct_key.rs`，
  可删除次数表在 `aggregate_window_distinct.rs`。见 [ADR-0430](docs/adr/ADR-0430-count-distinct-values-in-retained-window-frames.md)。
  分组聚合的 DISTINCT 由 `novarocks/scalar/functions/src/aggregate_distinct_input.rs` 统一包装，新增语义时在
  `aggregate_maintenance.rs` 的 `distinct_mode` 表态，见 [ADR-0479](docs/adr/ADR-0479-wrap-grouped-aggregates-for-distinct-input.md)。
  去重统计窗口在 `aggregate_basic/window.rs` 按绑定类型读取代表行，见 [ADR-0453](docs/adr/ADR-0453-bind-statistical-arguments-before-window-deduplication.md)。
  布尔和极值窗口按保留段原序折叠。BY 在 `aggregate_by_core.rs` 只在键严格胜出时更新可空载荷，见 [ADR-0461](docs/adr/ADR-0461-reuse-strict-winners-for-distinct-extrema-windows.md)。
  `novarocks/scalar/aggregate-functions/src/aggregate_window_adapter.rs` 依原帧和内核能力选择追加、撤回或重建。
  同目录 `aggregate_window_adapter/stream.rs` 的 `NumericFrames` 按重载和实际帧决定 SUM 与 AVG 的判重和累加次序。
  类型与维护资格见 [ADR-0454](docs/adr/ADR-0454-keep-numeric-aggregate-order-and-result-types.md)。
  见 [ADR-0406](docs/adr/ADR-0406-share-typed-ordering-and-preserve-window-frames.md)。

- `novarocks/scalar/functions/src/authoring/exact.rs` 用 `ExactPattern` 登记语法和转换用途。
  `temporal-functions` 提供时钟、AT 与日历重载，`conversion-functions` 贡献隐藏转换，
  `json-functions` 贡献 JSON 标量与构造器。共用时间、类型关系和 JSON 值操作在 Functions。
  语句环境按选定重载冻结。DATE 结果越界和转无时区时间戳的午夜溢出走数值行错。
  见 [ADR-0332](docs/adr/ADR-0332-bind-hidden-scalars-by-purpose-and-freeze-their-environment.md)。

- `novarocks/scalar/string-functions/src/**` 登记普通文本、二进制、URL、隐藏谓词与拼接。
  `functions/src/authoring/row/{runtime,values,bytes}.rs` 按选中实参绑定读器，
  先筛严格 NULL，再按成功载荷写出，实际展开字典时重验布局。文本包登记
  `split_to_map`，数组拼接由集合包贡献同名重载。正则保持源值、
  模式和后项的求值顺序。见 [ADR-0331](docs/adr/ADR-0331-separate-byte-layout-admission-row-demand-and-materialization.md)。
  跨族选择和冻结重验见 `novarocks/scalar/builtin-functions/tests/it/mixed_catalogue.rs`。

- `novarocks/scalar/collection-functions/src/**` 登记数组和 MAP 的逐行计算。
  `relation.rs` 与 `map.rs` 按重载使用类型化索引。条目按位置读字段，并集由原宿主准入，
  见 [ADR-0347](docs/adr/ADR-0347-use-typed-collection-keys-and-host-admission.md)。
  `collection_lambda/kernel/paired.rs` 按父行分别读取两侧集合，先探测键再调用原函数体。
  `value-arrays/src/hash_eq/key/probe.rs` 与 `functions/src/trino_hash.rs` 共同处理可观察的槽位和键哈希。
  静态严格 NULL 与逐行需求见 [ADR-0349](docs/adr/ADR-0349-order-collection-inputs-and-map-probes.md)。
  `collection_lambda/kernel/reduce.rs` 按每个父行的更新结果推进状态，空数组也调用结果体。
  严格输入与两个回调的原位置见 [ADR-0354](docs/adr/ADR-0354-bind-ordered-lambda-arguments-and-carry-state-between-requests.md)。
  `order.rs` 同时接入自然排序和原高阶比较器，后者保留独立的 lambda 绑定和请求。
  `functions/src/authoring/row/nested/operations.rs` 准备元素比较、排序和文本转换。
  可选常量折叠须核对实际宿主需求。递归共同转换与时间写入位于
  `conversion-functions/src/{array_common,temporal_assignment}.rs`。见
  [ADR-0333](docs/adr/ADR-0333-bind-nested-operations-and-call-protocols-per-overload.md)。

- `novarocks/scalar/expression/src/typing.rs` 拥有节点级定型、转换和原重载定稿。
  `novarocks/sql/parser/src/syntax_call.rs` 投影特殊语法的原实参，SQL 使用原语句准入并发射已定型转换。
  `rebind_unpublished_nullability` 沿实际端口保留来源、控制与同一重载。开发文本入口在
  `novarocks/scalar/expression/src/testkit/expression_text.rs`，与 SQL 共用迁移判定并核对实际环境。
  见 [ADR-0245](docs/adr/ADR-0245-scalar-typing-finalizes-the-original-overload.md)。
  CAST/TRY_CAST 的转换语境和 TRY 的错误作用域见 [ADR-0252](docs/adr/ADR-0252-trino-casts-and-row-error-scopes.md)。

- `novarocks/scalar/types/src/operator_function.rs` 冻结已迁入运算符的函数身份，数值与时间算术按此身份共同选型。
  `numeric-functions` 与 `temporal-functions` 顺序贡献重载，`value-functions` 提供比较和极值。
  数据量解析越界按行报告，TRY 可捕获。内部 LARGEINT 不参与二元算术。见
  [ADR-0328](docs/adr/ADR-0328-unify-arithmetic-selection-and-retire-internal-wide-operators.md)。SQL 的 `common/negation.rs` 按身份读实参并保持渲染边界。
  取负沿普通调用参与折叠，错误行保留原式。迁移规则见 [ADR-0244](docs/adr/ADR-0244-operators-are-identified-catalogue-functions.md)，
  遗留面见 [表达式层遗留面](docs/guides/zh/developer-guide/development/expression-layer-legacy.md)。

- `novarocks/execution/local-compiler/src/**`
  只消费已冻结的 package、pure function/connector facts，产生纯 `LocalProgram`；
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
  属性不选算法。Connector 同一作者签发规范输入 W 与可选完整存储 T；仅对应 T 的 plain
  physical Fixed 叶允许 W Binary，W 保留 T 各层 required 和其余完整事实，不能从 carrier
  或原 Field 注释猜 nominal。SQL 的原 value-conversion 作者在完整 source query 外层完成
  普通 S→V，V 保留 source NULL 与获准 Fixed(m)；普通 CAST/MAP/ROW 能力不扩大。
  原 event/writer assignment 在实际选行后以 CheckedWriteInputProjection 保留 V/W/T，
  Execution 在 Connector I/O 前将可达嵌套 required NULL 作为 Data 拒绝，再由原 scoped hydrate
  构造 W；父 NULL/偏移不可达槽不误拒绝。Connector 按 T 检查可达非 NULL 原 bytes 的定长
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
  `compiled_sort.rs` 接收输入，`sort/segment.rs` 分段稳定排序，`sort/candidates.rs` 增量保留 TopN 和排名同伴。
  `sort/cursor.rs` 接手存储，`exec/ordered_merge.rs` 按接收前缀推进，
  `operators/row_gather.rs` 按物理列组页，与 Join 共用取列。见 [ADR-0420](docs/adr/ADR-0420-merge-stable-segments-and-gather-ordered-pages.md)。
  全局有序由各路先排，`operators/local_ordered_merge.rs` 在 Task 内按键合成一条流，再由有序 Exchange 跨 Task 归并。
  分发与归并由 SQL 的 `contract_lowering.rs::lower_global_sort` 写进计划，会话属性 `distributed_sort` 和 `use_partial_topn`
  分别控制全排和取前若干行，见 [ADR-0475](docs/adr/ADR-0475-merge-ordered-lanes-inside-each-task.md)。

- `novarocks/execution/kernel/src/exec/chunk/{mod.rs,chunk_impl.rs}`
  `Chunk`（Arrow `RecordBatch` 包装）及 slot metadata mapping。

### 4.5 Pipeline Execution Framework

- `novarocks/execution/kernel/src/exec/operators/data_stream_sink/output_groups.rs` 与
  `novarocks/execution/kernel/src/exec/chunk/output_batch.rs`
  分别拥有准确流的发送组和收发共用的批构建器。`novarocks/execution/local-compiler/src/stream_sink.rs`
  在 Singleton 和广播降为同一路由表示前确定合批策略。普通无序关系 Gather 由各 driver 独立封出非空输入，
  组仍协调发送、撤回与结束，见 [ADR-0422](docs/adr/ADR-0422-seal-unordered-gather-inputs-per-driver.md)。
  Task 行、字节政策与 BE 的 `driver.max-page-partitioning-buffer-size` 决定目的批。
  原边允许且发送留存可开始时在组锁外编码，广播沿各流信用共用一份编码。
  见 [ADR-0319](docs/adr/ADR-0319-share-partitioned-output-batches.md)。

- `novarocks/execution/kernel/src/runtime/node_memory.rs` 通过原通知泵交付池余量和 Task 保证恢复。
  driver 每轮绑定原 Task，步界与解绑后复查原首因。池满时限制正增长 driver 的新摄取，
  已接输入和收尾继续。聚合状态列在必需块分配前按原游标让出。
  `runtime/query_memory.rs` 中每个算子实例按需开立子域，测量只保留被动观测。
  输入、续算、源头排空和时间片由原 driver 持有，见
  [ADR-0337](docs/adr/ADR-0337-account-query-growth-before-allocation.md) 与
  [ADR-0313](docs/adr/ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)。

- `novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs`
  从 `LocalProgram` 和本 Task 准确绑定的能力建立 pipeline；`builder.rs` 拥有共享图值。
  `build_node` 沿本地流式输入传递有限需求。算子私有的 `exec/operators/output_batch.rs` 保存已判定前缀和待交段，
  放大输出在复制前选段。见 [ADR-0370](docs/adr/ADR-0370-batch-operator-output-under-finite-demand.md)。
  `finish_linear_aggregate` 按完整分组键在 Task 内分路，各 Driver 用私有表完成自己的组，本地选路先做 `DriverV1` 混合，
  见 [ADR-0467](docs/adr/ADR-0467-complete-aggregate-groups-on-every-driver-of-a-task.md)。
  单父树沿受保护的 `build_node` 装配。最终图决定 driver 总数，按实际数量准备唤醒队列与 Runner 批。
  `GlobalDriverExecutor::submit` 接手整批，或把整批原样退回给执行作业。见 [ADR-0361](docs/adr/ADR-0361-assemble-local-pipelines-and-transfer-prepared-drivers.md)。
  `binding.rs` 定义 `ExchangeBindings`、`ScanBindings`，writer bindings 在 `runtime/task`。

- `novarocks/execution/kernel/src/exec/shared_stage/**` 提供共享阶段件，`novarocks/execution/kernel/src/exec/operators/setop/staged/**` 拥有 DISTINCT 集合运算的构建、探测与导出。见 [ADR-0243](docs/adr/ADR-0243-set-operation-shared-stages-and-exactly-once-placement.md)。

- `novarocks/execution/kernel/src/exec/pipeline/executor.rs`
  生产入口 `prepare_compiled_program_with_sink_materializer` 先建立计算图，再按实际 root DOP
  绑定 sink。change-stream 的独立 summary pipeline 加入同一 Runner 批和 DriverGroupCompletion，
  不等待 Task terminal，也不从请求 profile 猜贡献者数量。program 与 Task 能力分别传入，
  不能重建已删除的 construction plan bridge。

- `novarocks/execution/kernel/src/runtime/task/sink.rs`、`exec/pipeline/builder/compiled_writer.rs`
  Router 按原 static branch 绑定 connector route；fragment 级 summary 声明独立保留种类、作者与分支。
  全局分支顺序为原 sink 分支后接声明的 summary；表达式 root 保留原 branch 身份。
  作者在 driver 创建前冻结贡献单位，末尾 Source 创建核对全部单位已领取；各 summary pipeline
  加入同一 Runner 批。Router 出具 WriteCounts，ContentApply 节点出具 DeleteVerification。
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
  `novarocks/connector/api/src/connector/read_stack/split_enumerator.rs` 保留原自然末批与按依据归属的裁剪。全量、
  首刷及增量的数据计划共用覆盖合同。当前候选的全域验收见对应执行证据。

- `novarocks/execution/kernel/src/exec/operators/{write_layout_key,write_spread}.rs`
  分区亲和边的发送算子向已绑定 Connector 求分区键，Execution 按目的 Task 与发送端实际 DOP 扩散热点。
  `routing_only` 键穿过 `HierarchicalV1` 的实例级及 driver 级 hash，接收端在本地交换后将它剥离。
  `ByKey` 的输入和归属契约仍由原作者校验。writer 队列的空位准入、软占用阈值与真实 tracker
  见 `exec/pipeline/async_writer.rs`，TableWriter multiplex 的单行分帧另行生效。
  见 [ADR-0235](docs/adr/ADR-0235-iceberg-write-layout-and-data-plane-capacity.md)。

- `novarocks/execution/kernel/src/exec/pipeline/driver.rs`
  Driver execution logic.

- `novarocks/execution/kernel/src/exec/pipeline/global_driver_executor.rs`
  Global driver scheduling executor.

- `novarocks/execution/kernel/src/exec/pipeline/operator_exit.rs`
  算子只经 `Operator::begin_exit(reason)` 和 `Operator::poll_exit(cx)` 退出，返回即结束。
  `DriverRunner::exit_step` 按 source 到 sink 启动并轮询退出，等待者用 `ExitWait` 先登记唤醒再检查。
  每个算子的首个清理错误上报一次，其余写日志。清理错误只决定尚无结论的 Task。
  见 [ADR-0387](docs/adr/ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md)。

- `novarocks/coordination/worker/src/coordination/execution_job.rs` 先登记原作业，再向
  `preparation.rs` 提交一次性准备项。写者决定启动、确认 Driver 组停止并指示退役。
  `novarocks/execution/worker/src/task_job.rs` 持有原 Task、准备结果和回滚材料。
  它在启动前复查停止，推进未提交的 Runner 退出，按写者答复清理与移除接收端，见 ADR-0387。
  `task_job/control.rs` 按来源保管原错。同批投递失败先按决定库交出的名册分配引用，再逐 Task 结算。
  `shared.rs` 的 `FilterSenders` 在实际数据运行时登记发送作业，节点释放时收取。
  作业由 `novarocks/coordination/runtime/src/scope.rs` 登记并观察真实退出。
  见 [ADR-0378](docs/adr/ADR-0378-run-worker-node-executions-with-one-writer.md)。

- `novarocks/coordination/worker/src/host.rs` 的 `TaskScanSourceIssuer` 从接管记录签发扫描范围。
  `novarocks/execution/worker/src/scan_sources.rs` 按冻结的队列和扫描节点绑定查询内存。
  同包的 `host.rs` 用 `TaskPreparationView` 和 `PreparationControlLoan` 短暂取得原 Task 的控制。
  其他工作凭证与服务移交见 [ADR-0218](docs/adr/ADR-0218-work-credentials-and-credentialed-entries.md)。

- `novarocks/execution/kernel/src/exec/pipeline/dependency.rs`
  Operator dependency management.

- `novarocks/execution/kernel/src/exec/pipeline/schedule/**`
  Scheduling and observable event mechanisms.

- `novarocks/execution/kernel/src/exec/operators/scan/stream_source.rs`
  一个 scan Driver 直接 poll 同一条 Connector 流，每步最多消费一个输入块。
  宿主按轮次提供不透明的 `ConnectorTurn`，close 返回即读取已退出。
  Driver 在有可执行的下一步时按时间片让出，真实等待保留原事件与代次。
  见 [ADR-0313](docs/adr/ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md) 与 [ADR-0159](docs/adr/ADR-0159-driver-polled-connector-scan-streams.md)。

### 4.6 Exchange and Runtime

- `novarocks/execution/kernel/src/runtime/task/io/buffer_pressure.rs` 负责字节水位和原 Task 的输入等待。
  本地交换与汇聚按队列共享水位，远端发送按输出组累计留存，每个 Root 单独计算未确认容量。
  Root Sink 所在的 Driver 用 `novarocks/execution/worker/src/root_result_writer.rs` 逐步编码，只在接手新输入时检查池限制。
  `novarocks/execution/worker/src/root_result_channel.rs` 先取得真实发送位置，再按累计确认退队，未提供过的队尾段可以续写。
  `novarocks/coordination/host/src/delivery/relay.rs` 根据交付回执推进预取确认，暂时的读取失败由
  `relay/read_errors.rs` 在错误窗口内重取同一段。End 放进客户端队列后才记成功，见 [ADR-0396](docs/adr/ADR-0396-retry-root-reads-and-succeed-after-delivering-end.md)。
  见 [ADR-0365](docs/adr/ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md) 和
  [ADR-0393](docs/adr/ADR-0393-encode-root-results-on-the-driver-and-decide-reads-in-the-channel.md)。

- `novarocks/execution/kernel/src/runtime/exchange/endpoint.rs` 与 `runtime/exchange_slots.rs`
  一个 Task 的每个输入节点有一个接收端点，保存准确 roster、累计信用、队列和关闭状态。
  端点只有开放、正常关闭和失败停止三种状态，由自己的锁裁决。`endpoint/factory.rs` 一次造好端点，
  `novarocks/coordination/worker/src/coordination/directory.rs` 同时登记控制板和节点数据实例，按原身份授权读取。
  节点写者决定登记与封闭，`novarocks/execution/worker/src/data/{root,endpoints}.rs` 保存原通道和逐流答复，见
  [ADR-0397](docs/adr/ADR-0397-own-exchange-receive-endpoints-by-node-execution.md)。
  每个 Unit 具有独立对齐 backing，消费领取归还线路窗口，最后一个 Arrow 别名退出才归还真实分配。
  无序输入逐项核对领取与实际移交。位置分片按物理 cut 的 `OrderedPerStream` 逐流连续移交。
  严格 EOF 等待每个实际交付，见 [ADR-0311](docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)。

- `novarocks/execution/kernel/src/runtime/task/io/**`
  `exchange_edge.rs` 拥有 Installed/正常撤回门。逐流发送方以累计信用选完整 Unit 批次；
  `exchange_retained_payload.rs` 按原分配身份计量整个 Task 的待接管留存。原 Bytes 别名仍保管
  Work，直到实际退出。独立 End 经 Register，非空末批可附同一 End。
  `ExchangeStreamSender::stop` 丢弃未接管的数据，不通知对端，只等本机调用结束，见 ADR-0387 和 ADR-0397。
  另有 `result.rs` 与 `commit.rs`。

- `novarocks/execution/kernel/src/exec/operators/exchange_source.rs`
  Source operator for an exchange node: decodes retained wire Units under
  the consumer driver and coalesces available rows. The execution edge
  publishes the exact per-stream handoff and the source verifies End.

- `novarocks/rpc/worker/src/{exchange_data_plane.rs,exchange_transmitter.rs,exchange_grant_subscription.rs}`
  三项 RPC 方法的线路投影与传输，经 Worker 的 `ExchangeEndpoints` 找到节点执行持有的端点，由端点回答。
  每对进程一条授信订阅，只随连接重建，流的增减只改发送方的关注表。
  Register 和 Subscribe 建立使用控制位，Deliver 使用数据位。订阅响应仍按实际 stream 寿命结算。

- `novarocks/server/worker/src/worker_metrics.rs`
  从角色实际使用的同一个 `ExecutionRuntime` 读取原接收字节窗口与发送 scheduler；
  `exchange_flow_snapshot_available=0` 表示 Busy/Unavailable，不把旧值归零。
  分别观测实际 custody 准备与活跃的消费解码，观察用 Weak 保留原实例可见性。
  接收与发送分别采样，不可相加为原子退出或内存上界。窗口、输出缓冲留存与重放见 [ADR-0311](docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)。

- `novarocks/coordination/worker/src/local_activity.rs` 在本地观察 Task 和节点执行。超期只结束等待，不生成退休回执。
  `novarocks/execution/kernel/src/runtime/termination.rs` 定义两端的分离指标与迟到退出记录。

- `novarocks/execution/worker/src/{query_resources.rs,worker_task_execution/node_execution_host.rs}`
  `InstalledNodeExecution` 持同节点按 QueryId 共享的 `QueryContext` 和本次尝试的首因槽。
  Task 准备打开原 `MemoryTrackingContext`，沿 Execution `runtime/task/resources.rs` 的真实资源退出
  释放 Task 引用。结果别名按实际寿命持有原内存上下文。`active_tasks` 只作诊断，
  节点资源退休见 `coordination/writer/effects.rs`，实际退出还要等作业返回。见 ADR-0318、ADR-0378。

- `novarocks/rpc/worker/src/{exchange_transmitter.rs,runtime_filter_transport.rs}` 与
  `novarocks/execution/kernel/src/runtime/execution_services.rs`
  分别拥有带 `ExchangeCallActivity`、`RuntimeFilterSenderWork` 与 `TaskExecutionControl`
  的私有/受控提交入口。RF close 的本地分发栅栏与 sender 实际退出分别推进；
  sink IO shutdown 先封准入再等真实 live，停止等待不归还仍活责任。

- `novarocks/execution/kernel/src/runtime/runtime_state.rs`
  Runtime state for cache, runtime filters, and execution context.

### 4.7 Memory attribution and growth

- `novarocks/resource/memory/src/query_pool/**` owns the Worker pool, QueryId
  registry, Task scopes, residual transfer and per-attempt first failure.
  Ordinary allocations report from one 1 MiB thread slot. Drivers bind their
  original Task per turn. Query futures bind it per poll and actual destruction.
  Preparation and execution deliver the original failure at their safety points.
- `novarocks/resource/memory/src/lane/**` owns stable 64 B records, pointer-free 8 B
  `RecordRef`, allocation count and slot pin lifetime.
  `attribution/**` owns the size bands, thread bindings and explicit owner helpers.
  Scope closure transfers live bytes to residual. Final free uses the exact tail.
- `query_pool/growth.rs` accounts the target difference before growth.
  Actual allocations consume the operation balance once. Only conditional
  growth must fit the current pool. Mandatory growth can yield after posting. Exchange credit and Root ACK advance
  independently of the last storage alias. See [ADR-0337](docs/adr/ADR-0337-account-query-growth-before-allocation.md).
- `novarocks/server/process/src/memory_observation.rs` installs
  `AttributingAllocator<Jemalloc>` (System without default features).
  Pool balances, attribution facts, allocator/cgroup/RSS and metadata estimates
  are independent observations. Coordinator exports process observations.
- `novarocks/server/process/src/roles/worker/memory_pressure.rs` supervises
  allocator sampling and reclamation. `novarocks/resource/memory/src/pressure.rs`
  derives effective capacity and protection eligibility. Worker submits
  through the original Task. FE uses each report's capacity and full balances.
  See [ADR-0345](docs/adr/ADR-0345-park-growing-tasks-and-protect-the-worker-process.md).
- See [ADR-0318](docs/adr/ADR-0318-account-worker-memory-by-trino-query-hierarchy.md),
  [ADR-0167](docs/adr/ADR-0167-size-banded-allocation-attribution.md) and
  [memory boundary](docs/guides/zh/developer-guide/development/memory-boundary.md). Use
  `tools/ci/memory-model-checks.sh` for bounded Loom interleavings and Miri
  Tree Borrows checks of the actual allocation tail and final free.

### 4.8 Connectors / Catalog Backends / Filesystem

- `novarocks/query/statements/src/system_tables/**` 与
  `novarocks/catalog/service/src/completion_facts/system_source.rs`
  分别拥有系统表 Connector 与原语句快照 Source。目录行来自原 catalog generation，MV 行来自原产品事实；
  Source 持有原 typed pin、IO、CPU、Root 与结果窗口，取消后的物理退出可晚于语句结算。
  `novarocks/server/coordinator/src/server.rs` 组合静态注册表；`novarocks/maintenance/mv/src/freshness.rs` 区分基表缺失、
  对象/版本变化和其它类型化读取失败。MV 管理状态由
  `system.runtime.materialized_view_states` 提供，统计由 `SHOW STATS FOR` 提供，BE 拓扑由管理 API
  `GET /novarocks/v1/workers` 提供；上游依赖按状态绑定的对象与公开视图身份解析，见 ADR-0232、ADR-0428。
  元数据列举与任务传输的固定额度退役范围见 ADR-0227；Joint 只记责，不提供回复总字节容量。

- `novarocks/catalog/types/src/{naming,schema}.rs`
  Neutral catalog naming and schema vocabulary. It contains no catalog runtime
  or connector authority.

- `novarocks/sql/planner/src/catalog/memory.rs`
  SQL-owned local `PlannerMemoryCatalog`; it stores private planner facts and
  materializes only SQL catalog-visible values.

- `novarocks/catalog/service/src/query_catalog/**`
  Frontend-owned catalog membership and relation projection. The first table or
  view observation lives in the statement's `query_bindings.rs` scope. Historical
  lookup keeps the original Connector pin and derives its schema from the held
  metadata revision. Statement owners seal catalog observations after capture.
  A write session can still register the target it already admitted.

- `novarocks/connector/starrocks/**`
  Retired reference implementation. It is not registered by the Server
  connector manifest and provides no active product read capability.

- `novarocks/connector/iceberg/**`
  Iceberg control/execution contracts, catalog integrations, and storage facts.

  `src/read_snapshot/change_window.rs` 依次处理两端清单列表、删除索引和候选数据清单。
  `src/change_planning.rs` 逐文件比较可见性，`src/catalog_control/statistics/scoped_prepared_split.rs`
  按本次权限复核冻结端点。已准备的 Delta 共用差异描述，每次打开独立切分范围，
  见 [ADR-0423](docs/adr/ADR-0423-compare-iceberg-endpoints-once-and-recheck-frozen-descriptors.md)。

  Iceberg 写出类型边界见 [ADR-0178](docs/adr/ADR-0178-iceberg-write-type-boundary-and-variant-layering.md)：
  `commit/write_stack/` 冻结完整目标 schema，`commit/frozen_write.rs` 投影 SDK writer schema，
  `commit/write_adaptation.rs` 适配执行输入；Variant/uuid 数据写出准入与逻辑 Variant 读取分别属于 Connector。
  CREATE / ALTER ADD 在所有格式版本递归拒绝新 Variant 列；已有表的 DELETE、合法普通键 equality delete、
  TRUNCATE 与普通 metadata 修改保留原边界。schema ALTER 先在同一代 generation pin 做 Connector 纯准入，再执行原 MV / DROP 保护。

  分区亲和配方与求值器在 `commit/partition_key.rs`，用同一写出适配和 SDK 分区变换。
  `commit/write_stack/control.rs` 冻结成形设置，`commit/data_writer/streaming.rs` 与
  `commit/data_writer/staged_paths.rs` 保管 rolling writer、闲置关闭与每文件成功写出字节。
  `commit/write_stack/execution.rs` 向原 Task 账本预留尚未落盘的 Parquet 编码估计。
  写集载体与解码对象沿 FE Internal 按实际保留计量。紧凑条目承接解码回执，
  索引键、删除效果与转换并存峰沿同一作者申请。回执随实际保管退出。
  根结果 32 MiB 分帧仍由原载体约束。文件政策与容量作者见
  [ADR-0235](docs/adr/ADR-0235-iceberg-write-layout-and-data-plane-capacity.md)。

  Iceberg 意图、依赖与字段契约见 [ADR-0171](docs/adr/ADR-0171-commit-operation-model.md)，产物责任、复用与有界发布事实见 [ADR-0234](docs/adr/ADR-0234-operation-owned-artifacts-and-bounded-publication-facts.md)。
  所有 Iceberg 写会话共用紧凑接收、滚动写出与条目覆盖。收敛后的接收与提交规则见
  [ADR-0262](docs/adr/ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md)。
  - `novarocks/connector/iceberg/src/commit/file_layout.rs` 绑定数据文件排序、Bloom 列与路径设置。
    `commit/data_writer/streaming.rs` 按分区攒页后一起排序，缓冲写满后遇到逆序才另开文件，见 [ADR-0482](docs/adr/ADR-0482-sort-buffered-pages-before-writing-iceberg-files.md)。`distributed_rewrite/selection.rs` 判断能否按整文件整理，
    `distributed_rewrite.rs::select_removals` 保留共享删除并分别核对删除向量。见 [ADR-0473](docs/adr/ADR-0473-freeze-iceberg-file-layout-and-rewrite-scope.md)。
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
  - `novarocks/connector/iceberg/src/commit/write_stack/execution/cleanup.rs`：原 unsealed writer actor 持有准确 staged journal，首次清理启用现有 Connector 独立时间预算，保留原 scope、凭据与 I/O 能力；只在实际 DELETE 成功后移除原路径。Work 停止不取消已存在的清理义务，sealed 产物与 Unknown 仍保留原所有权及真实退出要求。

- `novarocks/connector/paimon/**`
  静态 Filesystem Catalog 的目录和表定义由 FE 经受管 S3 读取。当前字段与 SDK 数据快照分别固定，
  跨主体重绑只沿用首次输入，各自授权。BE 数据扫描尚未启用，见 ADR-0483 与 ADR-0484。

- `novarocks/storage/fs/**`
  Connector-neutral authorized object-store access. Its process-local
  `StorageAuthority` acquires and renews vended material for the consumer that
  signs the object request; attempt access still verifies exact scope. See
  ADR-0151 before changing credential ownership or renewal.
  Parquet 的行组与页由 `novarocks/storage/fs/src/physical_reader/parquet/leaf_facts.rs` 按同一列条件判断，
  `page_index.rs` 在选组后按列加载索引并逐列选页。叶序号由 Connector 的列绑定给出，见
  [ADR-0389](docs/adr/ADR-0389-judge-parquet-row-groups-and-pages-on-connector-bound-leaves.md)。

---

## 5. Core Execution Flows

### 5.1 SQL and Connector Path

1. A Trino client submits SQL to the `coordinator` HTTP statement entrypoint.
2. The frontend owns session admission, catalog resolution, planning, and
   supervised statement orchestration and common logical execution assembly.
3. 持久表属于外部 Connector。Iceberg 拥有 catalog 与 mutation 真相；Paimon 仅支持静态 S3
   Filesystem 元数据，数据扫描尚未启用。依赖与受管访问边界见 ADR-0483 和 ADR-0484。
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
   入口对不可用方法统一返回 `unimplemented`。当前 IDL 中旧双向 `Exchange` 占位由 CPA-10 清理，
   已删除的消息字段继续预留编号和名称。
   adapter 找到端点后交给它裁决。端点在锁外复制，再次取锁提交，重复投递只读累计事实。
   解码在消费 driver 上进行，失败即使原 RPC 应答未知也交原 Task owner。
4. The exchange source operator
   (`novarocks/execution/kernel/src/exec/operators/exchange_source.rs`) waits for every
   sender and authors Consumed only after the actual input consumes its final
   EOS; early withdrawal remains Withdrawn. MustDrain inputs cannot use ordinary
   demand withdrawal to authorize success. The Task checks them once, before it
   succeeds.
5. The execution job closes its Task's endpoints, and a node abort stops all of
   them. A close wakes blocked waiters and never waits for a copy in progress.
   A closed endpoint keeps only the final facts of each stream and answers
   replays until its node execution leaves. A stopped sender sends no notice
   and waits only for its own local calls. A lost peer cannot keep the Task
   running (ADR-0387, ADR-0397).

### 5.3 Distributed Task Execution Path

每段逻辑执行最多启动原轮。原身份的协议重放、订阅重连和结果页重取继续有效。
即使结果还不可见，也不得替换失败轮次或在同一语句内用新身份重算失败步骤。
多段语句保留先前效果。MV 刷新遇到短缺失败后，显式新提交仍须核验原 Pending。
见 [ADR-0329](docs/adr/ADR-0329-start-each-logical-execution-at-most-once.md)。

1. `novarocks/coordination/host/src/execution/execution_task.rs` 是每段执行从受理到结束的任务。
   它先放置，再由 FE 的 `novarocks/coordination/host/src/runtime/install.rs` 构造写者并运行。
   写者在注册表提交后启动逻辑核心。激活作业在数据运行时保管访问权与安装责任。
   `novarocks/query/statements/src/preparation/activation.rs` 在 DispatchExecutor 上准备激活材料并逐 Task 计长。
   原作业复核停止后安装反馈，将材料存入 `novarocks/coordination/host/src/runtime/activation.rs` 的 `ActivationSlot` 再通知写者。
   写入准备、视图展开、规划和编码的 CPU 入口见 `novarocks/query/table-write/src/execution/planning_cpu.rs` 和
   `novarocks/query/statements/src/planning_cpu.rs`。沿用原规划期限，见 ADR-0406。
   `novarocks/query/statements/src/coordination/projection.rs` 按原 Backend 快照冻结 Task 图。
   `novarocks/coordination/host/src/graph.rs` mints a `TaskIdentity`
   ({QueryExecutionId, StageId, TaskId, WorkerProcessId}) per placement and a
   `NodeExecutionRef` ({QueryExecutionId, CoordinatorProcessId, WorkerProcessId})
   per participating Worker process. A node execution exists only where the scheduler placed
   a task, so the number of node executions is a property of the plan and the
   splits, never of the cluster size.
   `novarocks/coordination/host/src/schedule.rs` 消费显式 Singleton/ScanWork/Spread/FollowSources policy，
   独立决定 source、各 writer route 和 finish 的实例集合；driver DOP 使用同一 query options
   冻结的域。manifest 从同一准确 placement 分别冻结 writer 与按种类的 summary-source Task 集合；
   各集合均属于原 Task graph，同一 Task 可承担多个种类，完成义务不能互相替代或跨 attempt 拼接。
2. FE 的 `novarocks/coordination/host/src/runtime/writer.rs` 按批应用事实，再结清作业退出。`writer/cores.rs` 在同一步把
   一个核心的输出交给另一个。封口和 Root 终态控制与状态帧按接收次序处理。
   `novarocks/coordination/host/src/subscription/read_record.rs` 在读到帧时占位，解码后填回。
   每代订阅一次只读一帧，写者应用后归还许可。未填的占位不挡取消、发送回报和注册表询问。
   `novarocks/rpc/coordinator/src/subscription/reader.rs` 只在等下一帧时判断 5 秒静默，超时后从已应用前缀续接。
   `novarocks/coordination/attempt/src/observation/retry.rs` 按节点计算连续失败时长。
   只有当前代首次追平或书签序号推进才能重置失败记录。
   写者按输出次序就地执行短动作，等待和慢析构交给登记在 `JobScope` 中的作业。
   `runtime/writer/split_turn.rs` 在同一步把进展和结论交给 Split 分配，再为可推进的源各起一个作业。
   Split 由发送作业在连接就绪后编码，写者只按量好的长度截取。
   停止业务时撤回未开始的业务发送，关闭操作有独立的作业作用域。失效时从消费端的交付记录
   判断末页是否已交出、Internal Ready 是否已被接受。交付后不重发。语句仍按首因和成功封定结算。
   Frontend Action 编排准备、领域发布和必要的最终确认。稳定 Source 在启动前接过原 Root 责任和访问能力。
   取消等待保留原件，计算就绪、启动观察结束、实际退出和未知结果分别处理。
   分工见 ADR-0198 和 [ADR-0370](docs/adr/ADR-0370-run-each-logical-execution-with-one-writer.md)。
   `novarocks/coordination/attempt/src/core.rs` drives creation headers and Task creation through Apply.
   Each operation gets one verdict per domain -- Apply / Idempotent / Older /
   Conflict -- and a domain never rolls back, which is why replaying the exact
   request is the prescribed recovery for an unknown outcome and a conflicting
   answer is fatal. `Accepted` proves Worker ownership before expensive
   preparation; `Installed` separately proves that local runtime installation
   completed. The Worker queues preparation on the actual local workers.
   The coordinator tracks the original submission and applied status prefix.
   FE 只发送 compiled package。BE 的 `CompiledPackageInterpreter` 解码并局部编译，
   `WorkerTaskExecutionHost` 绑定 Task 能力后准备 compiled pipeline；没有 v1 解码或树构造桥。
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
4. `novarocks/coordination/worker-decisions/src/{control,node_execution}.rs` owns pure BE-local
   admission and lifecycle decisions. `novarocks/coordination/worker/src/coordination/worker_control.rs`
   owns process-wide routing and drain. Each node execution has one writer in
   `coordination/writer.rs`. It decides requests and reports in queue order.
   `coordination/supervision.rs` preserves published decisions and collects the
   original jobs if the writer fails. See ADR-0378.
   A Task conclusion is first-wins with one refinement: an originating failure
   may replace the derived `Aborted(PeerTaskFailed)` placeholder exactly once.
   Worker 按实际可用准备线程推进已接管的任务，接管、安装和实际退出分别取证。
   `NodeExecutionCore` 区分有效订阅、断流后访问和本地放弃。终态保留不因读取和重放续期。
   每个节点执行一条当前代次的覆盖流，沿已应用的源修订号续接。见 ADR-0315。
   Task 控制记录、观察事实、修订号索引与待发变更由 Worker 进程预留覆盖。执行数据和输出缓冲沿原归属记账。
   见 [ADR-0373](docs/adr/ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md)。
5. 逻辑执行核心通过 `BeginConvergence` 指定收尾模式和远端期限。失败和取消时立即发出，不等结果读取停下。
   正常收尾要求中继已交出 End，且 Root 已成功结束。attempt 核心独自判断各节点是否关闭。
   创建头就绪只回传 `HeadersReady`，远端跟踪结束回传 `AllClosed` 或 `TrackingEnded`。逐节点结果交宿主统计和诊断。
   `novarocks/coordination/host/src/closing/record.rs` 按交入时间核对回执，严格早于有效期限才可确认。
   Release 和 Abort 在节点执行封闭时确认。最终计数由原 Task 实际停止后发布。
   关闭已确认且计数齐备时，核心把节点交为可读，收集作业用 `GetFinalNodeExecutionInfo` 短读有需求的运行时过滤器信息。
   到清理期限，核心对每段执行都放弃未到的计数并关闭观察。
   详见 [ADR-0350](docs/adr/ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md) 和 ADR-0401。
6. 客户端沿准确 continuation URI 的 DELETE 请求取消，Query Application 按原语句裁决。
   对可能已建立而尚未选定关闭操作的节点，attempt 核心选择 `AbortNodeExecution`，由宿主经
   `ApplyTaskControlOperations` 发送。HTTP 连接不是查询身份；旧连接寻址的 KILL / SHOW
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

- `QueryContext` / `MemoryTrackingContext`（[ADR-0339](docs/adr/ADR-0339-name-memory-contexts-by-lifetime.md)）
  `novarocks/resource/memory/src/query_pool/**` 按 Worker 和 QueryId 汇总用量。
  `InstalledNodeExecution` 持有本次尝试的首因槽与 RuntimeFilter 内存上下文。
  `MemoryContextGuard` 仅绑定本线程，`MemoryGrowth` 持有一次操作的增长余额。
  Execution 的 `runtime/query_memory.rs` 通过 `OperatorMemoryContext` 按需创建实例子上下文，
  测量行只保留 `MemoryTrackingObservation`。
  开发态压力测试由 `novarocks/observation/dev-controls/src/memory.rs` 声明动作，
  FE 的 `cluster_memory/manager/probes.rs` 控制新读，Worker 的 `memory_test_control.rs`
  在原输入位置等待。池等待、通道进展与物理回收分别验证，见
  [ADR-0409](docs/adr/ADR-0409-control-memory-tests-at-original-work-boundaries.md)。

- `TaskIdentity` / `NodeExecutionRef`:
  `novarocks/execution/types/src/identity.rs`
  The indivisible {QueryExecutionId, StageId, TaskId, WorkerProcessId} a task
  is addressed by, and the {QueryExecutionId, CoordinatorProcessId,
  WorkerProcessId} a backend holds on an attempt's behalf. Any component
  mismatching is fatal; neither is ever partially matched.

- `WorkerNodeRuntime` / `WorkerTaskControl`:
  `novarocks/coordination/worker/src/coordination/{worker_control/runtime,api}.rs` provide
  the Worker runtime and request ports. Pure decisions live in
  `novarocks/coordination/worker-decisions/src/**`. The Worker runs preparation,
  updates and release as supervised work. Track physical exit independently
  of protocol completion.

---

## 7. Configuration and Runtime

### 7.1 Role directories

- `novarocks run --etc-dir <role-directory>`
- `novarocks all-in-one --coordinator-etc-dir <coordinator-directory> --worker-etc-dir <worker-directory>`

`novarocks/server/process/src/deployment_config/role_directory.rs` acquires each role's
Trino 484 `config.properties` and Launcher `node.properties`, plus the role-local
`novarocks.properties`, optional `secrets.toml` and selected subordinate files.
The winning `coordinator` property selects the role. The launcher chooses one
data directory from `--data-dir`, the literal `node.data-dir`, or the installation.
Configuration preview uses the same preparation.
Freeze winning source locations and authenticate public references field by field. See [ADR-0282](docs/adr/ADR-0282-role-local-trino-properties-preparation.md)
and [role deployment](docs/guides/zh/user-guide/getting-started/local-testing.md).

### 7.2 Common settings

- `node.environment` and `internal-communication.shared-secret` are required in both
  roles. Derived deployment domains bind JWT, KDF and membership. The original environment
  and installation ID belong to public HTTP and process launch observations.
  `novarocks.internal-communication.transport` defaults to authenticated h2c. `automatic` and `pem`
  add TLS 1.3/h2 to RPC. See
  [RPC trust](docs/guides/zh/user-guide/security/internal-communication.md) and ADR-0110.
- FE 的 `query.remote-task.max-error-duration` 默认 60 秒。业务操作从首次可发、节点清理从选定关闭、
  状态订阅和 Root 读取从首个可恢复失败分别计时。每次可恢复失败时检查，已满窗口且连续失败至少 3 次才放弃。
  Root 读取收到任何正常回复就重新计时。
  它也决定 EXPLAIN ANALYZE 从计算就绪起最多等多久最终统计。
  见[内部连接与文件描述符](docs/guides/zh/user-guide/administration/resources.md#内部连接与文件描述符)。
- `task.termination-timeout` 在两端的 `config.properties` 中声明，默认 `1m`，最小 `1ms`。
  各自约束 FE 终止等待与 BE 本地观察，见[配置与关停窗口](docs/guides/zh/user-guide/administration/resources.md#本地终止期限)
  和[分离工作排查](docs/guides/zh/user-guide/administration/metrics-migration.md#查询停止后仍在运行的工作)。
- Primary HTTP and HTTPS listeners serve FE SQL, health and management. Port 0 requests OS allocation. Worker RPC uses fixed ports. See ADR-0334.
- `novarocks.runtime.*`, `novarocks.cluster.*` and `novarocks.server.*` select
  registered typed settings. `app_config/role_settings.rs` supplies the role,
  units, defaults and original validation of each runtime leaf.
- Both roles reject `novarocks.state-store.*` and `novarocks.application.state-store-policy.*`
  as unknown keys. The FE leaves existing database files untouched.

- Iceberg catalog 写入属性
  `iceberg.max-partitions-per-writer` 为正 SQL INTEGER，默认 100。
  catalog session 属性 `max_partitions_per_writer` 可在 1 到该值间覆盖。
  `iceberg.target-max-file-size` 接受正字节数或带单位的大小，默认 1 GiB，
  表属性 `write.target-file-size-bytes` 优先。表属性 `write.parquet.row-group-size-bytes` 默认 128 MiB。
  这些属性经 catalog properties 与 FE 写会话冻结。参见 [角色本地 Catalog 配置](docs/guides/zh/user-guide/configuration/catalogs.md)和 [Iceberg 会话属性](docs/guides/zh/user-guide/configuration/session.md#iceberg)。
  `iceberg.add-files-procedure.enabled` 接受字符串 `true` 或 `false`，默认 `false`。
  [ADD FILES](docs/guides/zh/user-guide/connectors/iceberg/dml.md#登记已有-parquet-文件) 按 catalog 启用，并使用原语句容量。

- Iceberg 清单读取的并发由 `iceberg.planning-threads`（规划统计）和 `iceberg.split-manager-threads`（扫描取分片与快照过期后的文件回收）限制，
  同一 catalog 代次的语句共用，0 表示逐份读取。作业在 `novarocks/connector/iceberg/src/read_snapshot/manifest_jobs.rs`，
  见 [ADR-0400](docs/adr/ADR-0400-read-iceberg-manifests-in-parallel-per-catalog-generation.md)。
  普通扫描由 `novarocks/connector/iceberg/src/typed_read/manifest_split_source.rs` 在取批时读清单，读完删除清单后边读边交，
  见 [ADR-0406](docs/adr/ADR-0406-discover-iceberg-files-while-splits-are-consumed.md)。刷新整端读取和指定文件集合仍在打开时完成发现。已准备的 Delta 见 ADR-0423。

- Iceberg FE 目录属性 `iceberg.materialized-views.refresh-snapshot-retention-period` 默认 4h，
  `iceberg.materialized-views.refresh-max-snapshots-to-expire` 默认 200，0 关闭刷新后维护。
  每表准备时独立观察 `maintenance_enabled`，不撤回在途操作。过期受 GC 约束，短保留期会影响旧读者。
  metadata 日志轮转独立。新结果表显式值优先，复用时继承，状态表按自身布局管理。
  见[物化视图的维护边界](docs/guides/zh/user-guide/connectors/iceberg/maintenance.md#物化视图的维护边界)。

- Iceberg catalog 维护属性
  `iceberg.expire-snapshots.min-retention` 与 `iceberg.remove-orphan-files.min-retention` 各默认 7 天。
  同 catalog 的会话属性 `expire_snapshots_min_retention` 与 `remove_orphan_files_min_retention`
  分别覆盖下限，两个 EXECUTE 的缺省 `retention_threshold` 均为 `'7d'`。
  示例见 [元数据维护的保留期与返回值](docs/guides/zh/user-guide/connectors/iceberg/maintenance.md#元数据维护的保留期与返回值)。

- `query.client.timeout` defaults to 5 minutes and `query.max-length` defaults
  to 1,000,000 UTF-16 code units. The coordinator serves SQL on its enabled
  primary HTTP and HTTPS listeners. The client supplies the username. The original
  statement owns the effective user, groups and public URI through delivery.
  Both roles classify public probes, management reads and internal calls separately.
  Each role installs its own catalog and credentials. Paimon currently supports filesystem metadata only.

### 7.3 Local Test Environment (Iceberg REST + MinIO + Spark)

开发与验证默认在本机 macOS 上原生进行：在当前 worktree 编译、运行 nextest 与 SQL/System 套件，外部服务使用本节的 Docker fixture。plan 不指定运行环境，也不把被测程序的编译、测试或运行搬进 Linux 容器、虚拟机或远端机器。只有获批 plan 把某个验证点列为 Linux 加测点时，才用 workbench 的 `novarocks-aliyun-ecs-dev`（`.agents/skills/workbench/skills/novarocks-aliyun-ecs-dev/`）申请任务独占的临时阿里云 ECS，只验证这些点；加测点的写法见 workbench 开发工作流契约第 8.9 节。
Linux 加测机使用 Ubuntu 24.04 amd64 和同地域 OSS，安装器接收该任务的 `--object-store-config`；现有 Ubuntu 24.04 共享节点显式选择 MinIO profile。见[Linux 准备入口](tools/dev/README.md)与[按需 Rust 验证](tools/ci/aliyun_ci/README.md)。Linux 安装器的 prepare 负责安装和缺失 fixture 的创建；check 是显式手动诊断，env 只输出环境。fixture 推荐版本与 recipe 集中在 `docker/fixture-inputs/versions.json`。
已有 fixture 直接用，不做自动 digest/BOM/版本/健康/能力检查；只有确实缺失时按推荐构建。损坏、不完整或未知状态报错交人工维护，不自动重建、升级或清卷。
阿里云 Ubuntu 24.04 OSS profile 默认使用 6 路 Cargo、系统盘 16 GiB swap 和 `vm.swappiness=60`。制镜时预置开机服务，工作实例首次启动时创建自己的 swapfile。Linux 加测按候选 SHA 记录。


The canonical local test fixture lives at `docker/iceberg-rest/` and is also
the CI fixture for the `iceberg`, `iceberg-compatibility`, and `iceberg-rest`
SQL suites. The Codex workspace manifest at
`.codex/environments/environment.toml` points setup at this directory.

共享 MinIO、stock/MV REST 和 Spark 使用 `nr-fixture-shared`。按
[测试环境说明](docker/iceberg-rest/README.md) 显式供给镜像、用
`docker compose up -d --wait --no-recreate` 启动并生成本工作树配置。工作树
使用 `docker/iceberg-rest/runtime/local/env.sh` 中的准确端点与角色目录。
维护者在升级窗口操作共享项目。独占用例消费 `nr-fixture-exclusive` 的独立端点、卷和网络。
专用 CI 可明确授权独占重置，一般开发在人工独占窗口使用该项目。
规则见 [ADR-0323](docs/adr/ADR-0323-consume-documented-sql-fixture-inputs.md)。

Start all-in-one with the generated role directories.

```bash
source docker/iceberg-rest/runtime/local/env.sh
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
`NOVAROCKS_READY`，其中 `role=coordinator`、`pid`、`process_id` 和已启用的 `http_port`、`https_port` 来自本次实际进程。
后台启动的编排必须等到这一行再连接，端口取本次实际 marker；不能只探测一个可能已被其他进程占用的端口。
`NOVA_ENV_TRINO_PORT` 是本地 fixture 导出的 Trino 端口。

SQL runner 经 Trino HTTP 协议运行。生成配置的 `[cluster]` 使用 `host`、`trino_port`、`user`，命令行使用 `--trino-port`。golden 与语料会话声明见 [SQL README](tests/sql/README.md#golden-格式)。
普通步骤的行答案由 Trino 录制，例外在步骤上用 `@non_trino` 或 `@skip_trino` 写明理由。`--mode record` 与 `--mode diff` 的用法见[验证、录制与差分](tests/sql/README.md#验证录制与差分)，规则见 [ADR-0433](docs/adr/ADR-0433-record-sql-expectations-from-the-engine-that-owns-each-step.md)。
用例遵循 [Trino SQL](tests/sql/README.md#sql-方言与用例作者)。runner 负责分句，`@expect_trino_error` 比较实际协议错误。
负向用例要说明当前保护的解析、名称解析、能力或执行边界。按第 3 节第 10 条处理历史拼写和已删除的函数名。

Run SQL tests with the generated runner config:

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg --mode verify --cluster-mode cross-process --cluster-size 3
```

Run cross-engine Iceberg compatibility tests where Spark writes through REST
Catalog + MinIO and NovaRocks reads the table:

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg-compatibility --include-explicit --mode verify
```

Run NovaRocks-only Iceberg REST end-to-end smoke (no Spark, NovaRocks both
writes and reads):

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg-rest --mode verify
```

Generate an Iceberg format-v3 table through Spark against the same REST Catalog
and MinIO services:

```bash
source docker/iceberg-rest/runtime/local/env.sh
docker/iceberg-rest/spark-sql.sh "$NOVAROCKS_SPARK_V3_SMOKE_SQL"
```

Inside the Docker network, Spark must use `http://rest:8181` for REST Catalog
and `http://minio:9000` for object storage. NovaRocks should use the host
endpoints from `env.sh`. Do not mix container endpoints into NovaRocks catalog
SQL.

SQL runner 在写结果和启动角色前检查全部所选成员的输入。调用为普通 schema 分配
唯一运行前缀，先执行原有 case/suite 清理，再针对实际可写 catalog 尽力清理本前缀。
READY 数据由 producer 深检，消费者保留同一次读取的 warehouse 和 manifest，
只注册本次独立 schema，清理时非 purge 解除登记并 RESTRICT 删除空 schema。
HMS 显式用例消费手工准备结果。System 场景仍拥有私有 REST/MinIO 与真实角色退出。
命名空间诊断和角色、用例及 fixture 的实际退出各自记录。真实验收基准为 1FE+3BE。

---

## 8. Development and Testing Standards

Use [test governance](docs/guides/zh/developer-guide/testing/test-governance.md) for new or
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
`tools/ci/dev-test.sh test -E 'package(novarocks-memory) & test(=isolated::reconcile::attribution_reconcile)'`，
原生列举用 `tools/ci/dev-test.sh list -E 'package(novarocks-memory)'`。
开发阶段用 `tools/ci/dev-verify.sh plan|run|resume|compose` 执行 Workspace 影响选择和 SQL/System 声明验证。
直接运行 nextest 时使用原生 filter，doctest 单独 `tools/ci/dev-test.sh doc`。
最终验证是目标提交的组合记录。必跑项按 approved plan 执行，未选 Workspace 常规项交给手动回归，SQL/System 回归范围按联合全量的实际运行记录。
默认 4 slots、无重试、非 fail-fast；原生资源组约束重型进程测试，不机械传全局串行。
nextest 日常最低 0.9.148，正式工具固定 0.9.148；缺工具、缺必要输入或选择为空时明确失败。
日常准备后前台 exec nextest 保留 TTY；`local-full-ci.sh --cargo-only` 独立调用批处理，
保存原始 nextest/JUnit 与 doctest 结果、全部监护记录及 `execution-index.json`。
release 用于必要的产品接线/发布检查，不再维护第二套日常功能矩阵。

窄 `cargo test -p <owner>` 是允许的快速内循环；它可能改变 feature 统一和重链接集合，不能当完整规范图。
新 worktree 的首次依赖编译、底层库编辑后多个测试/程序的必要链接、IDE 私有 check 缓存都是实际成本。
旧 18s/32s 仅是历史观察；当前 opt 取舍须引用本轮原始构建材料，不承诺提速。
IDE 测试按钮与私有 target 配置、清理责任见 [测试治理](docs/guides/zh/developer-guide/testing/test-governance.md#ide-与缓存维护)。

### 8.3 Code Quality

- `python3 tools/ci/fmt-workspace.py --check`；开发时去掉 `--check` 执行格式化。开发与 CI 共用此入口：从 `cargo metadata --locked --no-deps` 的 `workspace_members` 读取第一方包，再显式传给 `cargo fmt --package`。
- 禁止 `cargo fmt --all` 和直接对 `vendor/` 运行 rustfmt，也不得格式化 vendor 后把差异当成本地补丁。`--all` 会递归选择本地 path 依赖；第一方代码通过 `#[path]` 引用 vendor 源码时，必须在第一方模块声明上加 `#[rustfmt::skip]` 阻止递归，不能向 vendor 加格式化专用补丁。
- `cargo clippy --workspace --all-targets -- -D warnings`（CI 严格 Clippy 阶段；CI wrapper 另固定 `--profile dev --locked --target-dir target`）
- `cargo build`
- 全局基线只放宽 Databend 与 RisingWave 共同放宽的项：`Cargo.toml` 的 `[workspace.lints.clippy] result_large_err = "allow"`，根 `clippy.toml` 的 `too-many-arguments-threshold = 10`；`large_enum_variant` 与 `type_complexity` 保持默认。新增局部例外使用带理由的 `#[expect(lint, reason = "...")]`，不新增 `#[allow]`。升级 `rust-toolchain.toml` 时，负责修复新诊断，或按相同对齐规则调整并写明理由。
- 根 `clippy.toml` 默认禁止裸启动 API，是禁用清单的唯一出处；新增共享 crate 没有近邻
  配置时自动受其约束。BE 每个 Task 由原执行作业推进，准备线程由 Worker 的 Pool 收取。
  FE 每段逻辑执行的作业由 `coordination/jobs/scopes.rs` 登记和收取，见 ADR-0370。
  由服务或作业监督者负责收尾的私有提交点仅在最小位置写
  `#[expect(clippy::disallowed_methods, reason = "...")]`（类型禁令用对应 lint），
  不用共享 crate 全局 allow 绕过；例外必须说明真实 join/退出或服务移交边界。见 ADR-0414。
- Clippy 只读取离 crate 最近的一份 `clippy.toml`，不合并；修改根禁令时核对
  `rpc-trust`、`worker-decisions`、`attempt`、`logical-execution`、`query/statements` 的现有近邻限制并同步根清单，
  保留各自额外 API 限制。已核实的 FE 专用 crate 和测试基础设施以自身配置明确豁免；
  新增 BE 生产消费者或承担共享职责时，按实际依赖重新审查豁免和启动入口。
  `allow-invalid` 不证明某第三方方法已被匹配；第三方内部启动的范围和已知限制见 ADR-0414。
- 改动 crate 依赖时参考 [Connector 与公共编解码](docs/guides/zh/developer-guide/development/spi-boundary.md) 与 [Memory](docs/guides/zh/developer-guide/development/memory-boundary.md) 边界指南；依赖方向由 crate 结构与 review 维持，CI 不做依赖边界检查。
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
workspaces; source `docker/iceberg-rest/runtime/local/env.sh` when that
entry exists.

**Start the all-in-one test supervisor**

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
source docker/iceberg-rest/runtime/local/env.sh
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
source docker/iceberg-rest/runtime/local/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite <suite> --mode <verify|record> [--query-timeout 60] [-j 4]
```

With a generated runner config:

```bash
source docker/iceberg-rest/runtime/local/env.sh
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
source docker/iceberg-rest/runtime/local/env.sh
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

按[测试流程与结果判读](docs/guides/zh/developer-guide/testing/workflow.md)区分开发、PR 工程检查、手动默认和手动全量。
默认 SQL 与 System 成员不使用 Spark，依赖 Spark 的成员只能显式运行，见 [ADR-0404](docs/adr/ADR-0404-keep-the-default-regression-free-of-spark.md)。
PR 运行工程检查、静态文档检查，以及从 Rust 声明重建参考资料的比对，见 [ADR-0384](docs/adr/ADR-0384-rebuild-generated-references-on-pull-requests.md)。开发与默认不执行 Loom/Miri。模型在全量使用本轮身份独立执行。
手动 `tools/ci/local-full-ci.sh --scope default` 或 `--scope full` 可加 `--collect-all`，遇到准备、身份或清理问题仍须停止。
从手动运行目录的 `summary.md` 进入 `coverage.json`，分别核对成员、批次、调用终态和必要清理。
`tools/ci/regression-report.sh --run "$original" --history "$history"` 只比较指定目录，结果另存。
显式 SQL 和 System 尚未接齐，全量非零退出。不要拼接其它运行的通过结果。见 [ADR-0368](docs/adr/ADR-0368-separate-pr-checks-and-manual-regression.md)。

用 `tools/ci/dev-verify.sh plan --base origin/main --declaration "$decl"` 离线预览成员、入选理由、Workspace 缺口及运行前提。
`run` 冻结声明和选集，并在启动集群或 fixture 前完成所有选中侧的原生只读预检。每个有活动成员的 SQL/System 侧调用一次 runner，
每个 SQL 操作和 System 场景使用其自身期限。`resume` 只在当前 worktree 的同一运行内补未完成的义务。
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
| `novarocks/coordination/logical-execution/**`, `novarocks/coordination/attempt/**` | 逻辑执行决定选 `-p novarocks-logical-execution`。操作重放、Split 结算、订阅退避与逐节点关闭选 `-p novarocks-attempt`。涉及读流静默、关闭回执交入或失效接续时加 `-p novarocks-coordinator`。改动两核心交接或写者时覆盖两个核心及 `-p novarocks-query -p novarocks-coordinator` |
| `novarocks/coordination/host/**` | `-p novarocks-coordination -p novarocks-query -p novarocks-coordinator -p novarocks-coordinator-rpc`。交付或停机变化加 `-p novarocks-trino-http -p novarocks-server-process` |
| `novarocks/server/coordinator/**`, `novarocks/query/{statements,table-write,statistics}/**`, `novarocks/maintenance/{tables,mv}/**`, `novarocks/catalog/service/**` | that crate, plus `-p novarocks-worker -p novarocks-worker-server -p novarocks-worker-execution -p novarocks-worker-rpc -p novarocks-coordinator-rpc -p novarocks-rpc-transport -p novarocks-node-management` when the change crosses the FE/BE boundary |
| `novarocks/coordination/worker/**`, `novarocks/{server,execution,rpc}/worker/**` | `-p novarocks-worker -p novarocks-worker-server -p novarocks-worker-execution -p novarocks-worker-rpc -p novarocks-coordinator-rpc -p novarocks-rpc-transport -p novarocks-node-management` |
| `novarocks/connector/<name>/**` | that connector crate, plus `-p novarocks-fs` when authorized object-store access changes |
| `novarocks/cluster/types/**`, `novarocks/catalog/types/**`, `novarocks/scalar/types/**`, `novarocks/scalar/constant-types/**`, `novarocks/connector/api/**`, `novarocks/execution/types/**`, `novarocks/coordination/types/**`, `novarocks/scalar/expression-types/**`, `novarocks/*-codec/**`, `novarocks/rpc/proto/**` | the whole workspace: a shared vocabulary or wire format has no bounded blast radius |

**SQL/System 成员与容器。** 原生 `--list-declarations` 列出成员、功能和自有输入。专有测试文件变化触发所属存活成员，
包括删除用例仍依赖的预期 golden。对每个改动的容器写一条说明和理由，成员取 `"all"`、完整 ID 数组或 `[]`。
空数组只用于该改动确实不产生该容器的成员义务。容器的角色由用途决定。直接诊断仍可使用原跑法，准入与全量按 SQL suite、
System 场景归组。功能及 suite 表由原生列举生成，见 [测试治理](docs/guides/zh/developer-guide/testing/test-governance.md#功能声明发现与开发入口)。

**统计范围与成本。** 测试目标随 workspace 变化；用 `cargo metadata --locked --no-deps --format-version 1`
统计当前成员和声明目标，用规范准备的 Cargo artifact 统计实际启用的测试与程序，二者不混为 case 数。
SQL 用已准备 runner 的 `--list-suites` 与所选 suite manifest；成本记录实际拓扑、fixture 与退出，
不沿用固定二进制、suite 或 case 数量作为当前事实。

**Investigate timing failures with evidence.** Idle-expiration checks
such as `provider_pool_janitor_actively_expires_idle_entries`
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
must not overwrite a full run's raw result. See [failure and evidence boundaries](docs/guides/zh/developer-guide/testing/test-governance.md#失败与结论边界).

For SQL suites, read the first failure rather than the failure count: one
failing statement can leave the shared server in a state where later cases fail
for reasons of their own, so the count overstates the problem. Re-run a
suspected case against a clean server before attributing it to the change.

### 8.6 Rust Test Organization

Where a Rust test lives, what it may depend on and who supplies its input are
decided by the [Rust test organization guide](docs/guides/zh/developer-guide/testing/rust-test-organization.md).
Existing neighbours predate it and are not examples. Before writing a test,
choose its layer ([layer selection](docs/guides/zh/developer-guide/testing/rust-test-organization.md#选层)):
an end-to-end statement result belongs to the SQL suites and a single
function's values to Functions. Then answer the
[placement procedure](docs/guides/zh/developer-guide/testing/rust-test-organization.md#放置判定程序):

1. Whose property does the assertion protect? The crate that must change when
   it fails owns the test. Judge each test function by the production entries
   it calls, not by its file, file name or imports.
2. Are all needed crates allowed? The owner may depend on its production
   dependency closure, domain testkits of that closure, mechanical test support,
   and the input-contract producers listed for that owner in the guide.
   Execution may use Physical Plan and Local Compiler to build a LocalProgram.
   The catalog consumers in the table may use the function families required
   by the call. This permission excludes the full built-in catalog assembly.
   Across a composition with no production edge, a test whose expectation is stated
   against upstream raw input, such as SQL text evaluated in Execution, and
   whose property the layer table assigns to the seam goes to the seam test
   package (`tests/compile-to-execute`). Its helpers are private to `tests/it`.
   No workspace member depends on the seam package.
   Keep Rust unit and integration tests independent of Docker fixtures.
   Put checks that require those services in SQL suites or System scenarios.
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
[migrating existing tests](docs/guides/zh/developer-guide/testing/rust-test-organization.md#存量测试的迁移):
judge it per test function, rewrite it onto the public entry where possible,
delete the replaced test, and record, in the plan and the PR description,
which test now asserts each protected property or which retirement ends it.
Untouched legacy tests stay as they are. The guide wins where this summary and
the guide differ.

## 9. Suggested Starting Points for Typical Changes

- **语句准入、交付与作业监督** 见 ADR-0422、ADR-0427、ADR-0414 和 ADR-0378。
  层级调度从 `novarocks/query/admission/src/admission.rs::QueryAdmission::advance` 进入，
  原查询观察和拒绝计数见 `novarocks/query/statements/src/query_control/client_lifecycle.rs`。
  先看 `novarocks/coordination/worker/src/coordination/{ports,execution_job,shared}.rs`、
  `novarocks/coordination/worker/src/host.rs` 和
  `novarocks/execution/worker/src/worker_task_execution/execution_host/execution_job.rs`。
  Task 实际资源退出见 Execution `runtime/task/resources.rs`；
  算子退出和未启动 Runner 的收尾见 [ADR-0387](docs/adr/ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md)；
  sink、RF、exchange 与 scan 分别沿自身受控入口和原 join owner。
  裸启动禁令查根 `clippy.toml`，近邻配置不合并；先确认实际 owner 与生命周期，
  不把协议 terminal、取消请求、guard 计数或源码形状当退出证明。

- **SQL / parser / planner changes**: use `novarocks/sql/parser/src/{parser,printer}/`
  and `novarocks/sql/parser/tests/it/` for syntax. Analysis and planning start in
  `novarocks/sql/planner/src/{analysis,analyzer,semantic}/**`,
  `novarocks/sql/planner/src/optimizer/**` and `novarocks/sql/planner/src/planner/**`.
  完成物理计划的 C/B 等待图、输入消费分类与 SCC 的单一作者是
  `novarocks/execution/physical-plan/src/wait_graph.rs`；SQL 原 `distributed/build/wait_graph.rs`
  保留 facade，`contract_lowering.rs` 在冻结前确定 CTE 留存，并准确拒绝必需数据环。可选过滤的 FE 首等与 `phased` 的
  扫描次序由 FE 在同一张图上逐组试加，成环的组撤回。FrozenPlan 验证使用同一作者重新核对；观察式入口的图阶段
  沿原调用者 checkpoint，不能回落到 plain 验证或宣称其他 legacy 验证遍历也已受控。
- **表达式单元契约/编译**：先读
  [ADR-0238](docs/adr/ADR-0238-self-contained-expression-units-and-explicit-environments.md)，
  从 `novarocks/scalar/expression-types/src/{unit,builder,claims,request}.rs` 开始，编译入口在
  `novarocks/scalar/expression/src/compiled.rs`。节点端口、根及关系站点由 physical-plan 核对。
  SQL 降级调用表达式层的标量调用作者，并保有关系调用站点和来源核对。
  package 冻结和 BE 解码阶段只校验原始事实。折叠与标量调用作者见
  [ADR-0242](docs/adr/ADR-0242-constant-folding-compiles-expression-units.md)。
  `novarocks/query/statements/src/preparation/required_constant_eval.rs` 直接编译必需常量的
  零端口单根单元，在同一原语句工作范围内求值。
- **Package decode / compiled preparation**：从 `novarocks/execution/plan-codec/src/physical_package_v2/**`、
  `novarocks/execution/worker/src/worker_task_execution/{compiled_package.rs,execution_host.rs}`
  与 `novarocks/execution/local-compiler/src/**` 开始；Task 能力投影见 `compiled_scan_binding.rs`、
  `compiled_writer_binding.rs`、`compiled_runtime_filter.rs`，pipeline 见 Execution
  `exec/pipeline/builder/compiled.rs`。先读 ADR-0185，禁止恢复 v1 decoder/构造桥。
- **Trino protocol behavior**: inspect `novarocks/query/trino-http/src/{server,driver,registry,body,error_mapping}.rs`;
  read ADR-0203 and ADR-0217 before changing page acknowledgement or completion projection.
- **DDL/DML behavior**: inspect `novarocks/query/statements/src/sql/**` for
  admission and routing, then the specific flow under
  `novarocks/query/table-write/src/execution/**` (`insert.rs`,
  `delete/**`, `mutation_flow.rs`, `truncate.rs`, `add_files.rs`,
  `iceberg_writer.rs`); catalog/table DDL is in
  `novarocks/catalog/service/src/statement.rs`.
  `novarocks/query/statements/src/service/statement_session/statement_action.rs` 管原语句，
  `novarocks/query/statements/src/statement_computation.rs` 驱动公共计算。
  `novarocks/query/table-write/src/statement_publication.rs` 管写入发布，
  `novarocks/query/table-write/src/rewrite/distributed_rewrite.rs` 保管重写会话。
  Common logical execution policy and identity are in `novarocks/query/statements/src/coordination/**`.
  Preserve cumulative effects through `novarocks/query/statements/src/api/result.rs`
  and Trino success/error projection; consult ADR-0198 and ADR-0217 before changing these boundaries.
  资源修改沿原 worker、Transport 与实际结果持有者；保留 typed Source、完整 D 和实际退出证据。
  局部组件通过不证明真实 FE/BE 调用面或最终全工作区验证完成。
- **Iceberg 数据文件成形与写集容量**见
  [ADR-0235](docs/adr/ADR-0235-iceberg-write-layout-and-data-plane-capacity.md)。
  路由从 Connector `commit/partition_key.rs` 到 SQL `planner/distributed/build/contract_lowering.rs`，
  在 LocalCompiler `lowering.rs` 冻结局部布局，由 RPC 适配器的 `compiled_writer_binding.rs` 绑定执行能力，
  由 Execution 的 `write_layout_key.rs`、`write_spread.rs` 与原写入交换消费。
  配置和 writer 生命周期见 Iceberg `catalog_config.rs`、`commit/write_stack/{control,execution}.rs`。
  FE 回执见 `novarocks/query/table-write/src/write_result.rs` 与
  `novarocks/query/table-write/src/write_session/computation.rs`。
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
  FE 的 `connector/data_mutation.rs` 保管一次性计划和原发送证据，未知时在本句核对一次。
  `novarocks/query/table-write/src/write_session.rs` 按实际目标编码，Worker 在 `compiled_writer_binding.rs`
  共享匹配同一配方和输入的准备结果。各 driver 独立打开文件。见 [ADR-0380](docs/adr/ADR-0380-keep-mutation-plans-in-the-statement-and-share-writer-preparation.md)。
  单次发送结论由 `commit/attempt/observation.rs` 的 journal 拥有，prepared owner 在 `catalog/publication_send.rs`；冻结恢复载荷与桥接证据在 `commit/recovery.rs`、
  `commit/attempt/observation.rs`。REST CTAS 和普通 CREATE TABLE 由 `catalog/rest.rs` 选择最终位置。
  `catalog_control/staged_create.rs` 在 REST 新建时按替换意图和位置选择暂存创建或立即建表再追加。
  `staged_create/replacement.rs` 为已有表构造同一 UUID 下的新定义，`staged_create/publication.rs` 按原 main 提交新根。
  REST 定义建表和零行 CTAS 发布空追加，零行 INSERT 跳过提交。INSERT 与文件登记在每轮核对字段和分区，
  见 [ADR-0468](docs/adr/ADR-0468-publish-iceberg-replacements-against-the-original-table.md)。
  MV 全量刷新与重分区在同一次基准 CAS 中依次发布 delete 和 append。
  读 [ADR-0171](docs/adr/ADR-0171-commit-operation-model.md)、[ADR-0179](docs/adr/ADR-0179-iceberg-publication-lifecycle-and-evidence.md) 与 [ADR-0198](docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) 后再改身份、字段继承、派发或清理授权。
  BE seal 先不可回退撤销 writer 删除权；FE 收齐后做本地交接。缺产物清单不能报 cleanup Complete。
  `rest_protocol/http.rs::send_once` 在最后一次本地 I/O 准入之后、交给传输之前领取变更授权。
  孤儿清理与快照过期回收共用 `catalog/object_deletion.rs::ObjectDeletion::send`，按实际批调用或单文件调用分别授权。
  回收按物理对象核对存活引用，见 [ADR-0408](docs/adr/ADR-0408-reclaim-expired-iceberg-files-by-physical-reference.md)。
  领取 journal、候选分组和授权均不代表已确认提交。分离后不能启动新业务变更。
  精确 operation-owned cleanup 与扫描 GC 各自使用原授权。显式 `EXECUTE remove_orphan_files`
  由原 Iceberg Connector 核对准确表对象、固定截止时间、完整有效文件名后逐批删除，
  保留已确认的部分回执直至实际退出。自有 ref 成熟回收、首次观察状态族与无表锚 CTAS 根扫描均已退役。
  CTAS 确定失败时由原写会话或建表 operation 按准确所有权处理对象。Unknown 和崩溃遗留对象保留。
  写语句沿原查询或会话期限，Connector 请求及清理仍各按原有期限和预算运行。
  三项元数据维护的提交、删除与 SQL 结果契约见 [ADR-0243](docs/adr/ADR-0243-statement-authorized-iceberg-metadata-maintenance.md)。
  快照切换与统计解除引用由 `novarocks/connector/iceberg/src/catalog_control/metadata_maintenance/recovery.rs` 按轮准备。
  目录 CALL 与表过程保留各自的权限与结果，见 [ADR-0474](docs/adr/ADR-0474-restore-iceberg-main-and-remove-statistics-by-snapshot.md)。
  必要业务事实与原 receipt/cause 由同 canonical `ConnectorWriteNeededReady` Arc 保管；
  `novarocks/query/table-write/src/write_session/publication_call.rs` 保留同一 Connector F 到真实退出，安全 GC 由同 Call 的残留继续驱动。
  NeededReady、cleanup Pending/Observed、实际 F 退出及库存 Disposed 不可互换；封存必要 finalize 失败不能授权最终 CTAS publication。
- **Execution semantics/operator behavior**：先核对 `novarocks/execution/local-compiler/src/**` 和
  `novarocks/execution/local-program/src/**`，再看 Execution `exec/pipeline/builder/compiled.rs`、
  `exec/operators/**`；`exec/node/**` 仍有共享值类型和运行能力，不能当旧树整片删除。
- **Scheduling/parallelism**: inspect `novarocks/execution/kernel/src/exec/pipeline/**`.
- **Exchange behavior**: inspect `novarocks/execution/kernel/src/runtime/exchange.rs`,
  `novarocks/execution/kernel/src/runtime/task/io/**`,
  `novarocks/execution/kernel/src/exec/operators/exchange_source.rs`, and
  `novarocks/rpc/worker/src/{exchange_data_plane,exchange_transmitter,exchange_grant_subscription}.rs`.
- **Statistics collection/publication**: inspect
  `novarocks/query/statistics/src/{application,attempt_executor,service,read,publication}.rs`,
  `novarocks/query/statistics/src/collection/preparation.rs`, and `novarocks/query/statistics/src/decoded.rs`.
  Check statement permit release at settlement. Follow actual CPU and Connector work, captured bindings and retained results through physical exit.
  `novarocks/query/statements/src/io_admission.rs` separates ordinary refusal from actual quiescence.
  Structural migration does not establish whole-family cluster qualification or resolve recorded failures.
- **Materialized views**: inspect `novarocks/maintenance/mv/src/actions/{mv_action,mv_read_action}.rs`,
  `novarocks/maintenance/mv/src/{service,service/adapter}.rs` for Action routing, the product gate,
  process-local readiness and connector activation. Connector publication, Current projection,
  cumulative effect, necessary finalization and physical retirement retain separate facts.
  MV query rewrite is an optimizer concern under `novarocks/sql/planner/src/optimizer/**`.
- **Distributed task execution**: 先读
  `novarocks/coordination/logical-execution/src/**` 的单次授权和失败裁决、
  `novarocks/coordination/attempt/src/**` 的单次协议与 `novarocks/coordination/types/src/**` 的被动消息；
  `novarocks/coordination/host/src/execution/{supervisor,runtime_registry}.rs` 负责准备、登记和观察退出。
  FE 从 `novarocks/coordination/host/src/runtime/writer/run.rs` 看单段执行的主循环，
  从 `runtime/supervision.rs` 看失效收尾，从 `runtime/running.rs` 看停机如何等待原任务退出。
  `novarocks/query/statements/src/coordination/projection.rs` 绑定原图，`novarocks/rpc/coordinator/src/send.rs` 接入 RPC。
  `novarocks/coordination/host/src/{send,closing}/` 负责发送回报与关闭接续。BE 侧看 ADR-0378、
  `novarocks/coordination/worker/src/coordination/**`、`novarocks/coordination/worker-decisions/src/**`、
  `novarocks/rpc/worker/src/task_protocol.rs` 与 `novarocks/execution/kernel/src/runtime/task/**`。
  保持 Installed/normal-close 的准确 edge-open 门与各域 Apply/Idempotent/Older/Conflict。
  每段执行只允许一个写者。写者失效后，监督层不得再读失败核心或重置远端清理预算。
  分布式部署与 all-in-one 使用同一条 RPC 路径。见 ADR-0198、ADR-0335 和
  [ADR-0370](docs/adr/ADR-0370-run-each-logical-execution-with-one-writer.md)。

- **Connector behavior**：读取 `novarocks/connector/**` 与 `novarocks/storage/fs/**`。
  sealed manifest 注册 Iceberg、MySQL 和 Paimon。MySQL 支持元数据、当前读取、对象管理、分阶段写入与行级变更，Paimon 仅启用静态 S3 Filesystem 元数据。
  恢复须待上游支持 Arrow 60 与 zstd 0.14，并满足 ADR-0138，见 ADR-0204。
  StarRocks is retired and must not be restored through a local-binding config
  or runtime fallback.
- **Connector scan execution**：从
  `novarocks/connector/api/src/connector/read_stack/page_stream.rs` 查看流契约和 `ConnectorTurn`。
  `novarocks/execution/worker/src/connector_scan_source/stream.rs` 在同一流内管理 split 领取、
  后继预备及退出。 `novarocks/execution/kernel/src/exec/operators/scan/stream_source.rs`
  使用宿主观察区分协作与外部等待。每个 scan Driver poll 一条流，fan-out 由 builder
  在 scan 分支内装配，close 返回即退出。
  见 [ADR-0313](docs/adr/ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md) 与 [ADR-0159](docs/adr/ADR-0159-driver-polled-connector-scan-streams.md)。
- **FE/BE interface behavior**: inspect `novarocks/server/coordinator/src/**`,
  `novarocks/query/statements/src/**`, `novarocks/coordination/{host,worker}/src/**`,
  `novarocks/rpc/{coordinator,worker,transport}/src/**`, `novarocks/execution/worker/src/**`, `novarocks/server/worker/src/**`, and the neutral contracts under `novarocks/connector/api/**`
  (Connector). Catalog generations belong to `novarocks/catalog/service/**`.
- **Optimizer observability / plan-shape regression**: see
  `novarocks/sql/planner/src/explain/**` for the EXPLAIN formatter. Every physical
  level prints one Trino-format `Estimates` line below a node, written by
  `explain/estimates.rs` when the plan freezes. `?` marks a value without a statistical base.
  `EXPLAIN ANALYZE VERBOSE` adds `Reorder joins cost` to inner joins chosen by cost.
  `compiler/rule_statistics.rs` records what each rule and step costs, for `optimizerRulesSummaries`
  and `system.runtime.optimizer_rule_stats`.
  See [ADR-0399](docs/adr/ADR-0399-report-planner-estimates-and-rule-costs-in-trino-form.md).
  `SET SESSION disable_optimizer_rules = 'RuleA,RuleB'`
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

Before execution, follow [test governance](docs/guides/zh/developer-guide/testing/test-governance.md)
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
已获批计划的明确必跑项仍须执行。格式与示例见 [测试治理](docs/guides/zh/developer-guide/testing/test-governance.md#功能声明发现与开发入口)。

A plan task that adds Rust tests also states their placement: which existing
subject file it extends, or why a new file is needed, following
[test placement in plans](docs/guides/zh/developer-guide/testing/rust-test-organization.md#plan-中的测试落点).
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
周期调度与共享证据服务尚未交付，G7a/G7b 已取消。详见 [测试治理](docs/guides/zh/developer-guide/testing/test-governance.md)。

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
[测试治理](docs/guides/zh/developer-guide/testing/test-governance.md#构建选择与控制授权)。
HMS 私有完整矩阵缺输入仍记 `NOT_RUN`，局部单测不替代原输入与真实退出。

RWM-10c 承接 LNP-3A/LNP-3D、MV storage-contract 与 System 中非聚合冷恢复、配置/paused、Unknown、
迟到效果和管理接续的性质。RWM-10d 拥有剩余的运维声明与明确重建入口，以及旧 CALL/directive 的退役。
7B4 承接 SUM/COUNT、聚合状态和聚合冷恢复。7B5 承接 V/S 身份、发现/CREATE/DROP、路由与
materialized S/fallback。7B11 承接文档格式、独立图与 shared-document-revisions。
唯一产品 owner 在替代保护实际通过后逐项退役旧载体。G2 的授权限于原 MV Accelerator family。
