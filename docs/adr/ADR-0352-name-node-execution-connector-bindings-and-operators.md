---
id: ADR-0352
title: "Name node execution, connector bindings and operators by responsibility"
domain: [architecture-vocabulary]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0216
    scope: "NodeExecution replaces Participation for shared protocol state on one Worker process. Task, QueryContext and handle rules remain active."
    link: "ADR-0216-execution-vocabulary-participation-task-and-handles.md"
  - id: ADR-0297
    scope: "The private final node execution observation RPC changes its name and path. Other RPC and configuration rules remain active."
    link: "ADR-0297-name-engine-concepts-by-responsibility.md"
  - id: ADR-0331
    scope: "Connector calls use connector_call_started. The separation of dispatch, invocation, sends and outcomes remains active."
    link: "ADR-0331-name-sends-by-observed-facts.md"
date: 2026-12-18
provenance:
  - "discussion: 2026-12-18 节点执行、连接器绑定和算子命名"
code-anchors:
  - "novarocks/execution/types/src/identity.rs (NodeExecutionRef)"
  - "novarocks/coordination/attempt/src/remote_node_execution.rs (RemoteNodeExecution)"
  - "novarocks/rpc/codec/src/rpc.rs (GetFinalNodeExecutionInfo)"
  - "novarocks/connector/types/src/read.rs (ConnectorReadBinding)"
  - "novarocks/connector/types/src/write_input.rs (ConnectorWriteBinding)"
  - "novarocks/connector/api/src/connector/read_stack/split_enumerator.rs (ConnectorSplitEnumerator)"
  - "idl/novarocks/physical_package_v2.proto (ConnectorBindingDefinition)"
  - "novarocks/execution/kernel/src/exec/pipeline/driver.rs (Driver)"
---

## 问题

一次查询执行可以跨多个 Stage，在同一个 Worker 上创建多个 Task。读代码、计划和诊断时，如何分清共享协议状态、资源账户、连接器身份和具体算子？

## 背景与执行事实

假设第一个 Stage 在 A、B 两个 Worker 进程执行 T1、T2，第二个 Stage 在 A 执行 T3。按阶段分组得到 {T1, T2} 和 {T3}，按节点执行分组得到 {T1, T3} 和 {T2}。同一 Worker 地址重启后会获得新的进程身份。查询资源上下文还可能在同一查询的不同尝试间复用。

两个目录可以同时使用 Iceberg，同名目录的版本也可以不同。连接器名能选中实现，完整目录句柄才能选中读写所用的目录代次。一个连接器还可以分别提供枚举、打开页面源及写入等能力。

## 考虑过的选项

- **采用按职责区分的名称。** 沿用 Trino 的 Connector、SplitSource、Driver 和 Operator 等概念，用节点执行表达 NovaRocks 跨 Stage 共享的工作。保留现有线程、调度和发布模型。
- **设计否决。** 用 Stage、Task、查询内存账户或 Worker 地址作为共享协议身份会丢失分组或尝试、进程边界。用实现名取代目录句柄会混淆同一实现服务的不同目录。
- **成本否决。** 同时维护两套私有 RPC 路径和两份已绑定目录名会增加注册、生成和一致性检查成本。当前部署按完整版本切换。

## 裁决

1. `NodeExecution` 指一次查询执行在一个 Worker 进程上共享的协议状态和工作。`NodeExecutionRef` 保留查询执行、协调进程、Worker 进程三项身份。FE 用 `RemoteNodeExecution` 跟踪共享头、关闭确认和待收计数，`RemoteTask` 保管单个 Task 的待发输入。Worker 的 `NodeExecutionConfig` 供纯核心使用，`NodeExecutionHostConfig` 管宿主配置。`QueryContext` 仍是资源上下文。
2. [ADR-0350](ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md) 中的 Participation 按节点执行理解。创建头、先到的中止、订阅恢复、独立确认关闭和留存规则不变。收齐关闭证据后，符合条件的每份引用可经数据端点执行一次 `/novarocks.NovaRocksGrpc/GetFinalNodeExecutionInfo` 一元诊断短读。沿用原认证与期限，诊断缺失不补零。关闭和中止仍经 `ApplyTaskControlOperations`。
3. `Connector` 表示实现，`Provider` 可用于页面源、凭据等具体能力。`connector_call_started` 只证明进入连接器，排队、外部发送、可能写入和提交结果仍各取原证据。未选版本时 `CatalogConnectorBinding` 保存目录名和实现名。`ConnectorReadBinding`、`ConnectorWriteBinding` 各持一个 `CatalogHandle` 和实现名。表、视图、Split、角色属性、载荷和本地效果代次仍按独立来源核对。
4. 计划包内读写引用按显式 `connector_binding_id` 查表。目录名和版本取自同一句柄。`ConnectorBindingDefinition` 预留第 3 项及原名，原始包按通用退役字段规则拒绝。分区身份只在计划内使用 `connector` 标签。湖上字节、外部配置和 Trino 标准字段保持原契约。
5. `ConnectorSplitSource` 向引擎交付批次，`TypedConnectorSplitSource` 保存实现方类型。按 [ADR-0271](ADR-0271-iceberg-change-window-facts-and-complete-enumeration.md) 读取变更窗口时，连接器内部推进完整枚举的接口称 `ConnectorSplitEnumerator`。页面源工厂仍接收原请求、执行资源和选项。[ADR-0158](ADR-0158-bounded-parquet-range-preparation.md)、[ADR-0159](ADR-0159-driver-polled-connector-scan-streams.md)、[ADR-0192](ADR-0192-provider-work-units-share-one-runtime-split-path.md) 和 [ADR-0320](ADR-0320-cancel-scan-reads-without-waiting-for-file-io.md) 中 Worker 的旧 Typed 扫描按 `ConnectorScan` 路径理解。保留原准备、轮询与取消语义。
6. `DriverFactory` 按流水线并行度创建 `Driver`，调度单元称 `DriverRunner`。具体算子与创建它的工厂使用同一词根，分别以 `Operator` 和 `OperatorFactory` 结尾。`SourceKernel`、`TransformKernel`、`SinkKernel` 与 `StepOperator` 保留各自接口职责。原始 Profile 保留 Pipeline 和 Driver 实例，合并后算子归属和计数聚合规则不变。

## 接受的妥协（诚实记录）

私有协议、生成客户端、管理 JSON、EXPLAIN、Profile 和监控读者需要同版切换，回滚也要覆盖双方。历史 ADR 和诊断材料仍会出现原名。新名称只区分职责，不能由名称推断任务退出、发布成功或调用次数。

## 何时重新评估

若 Worker 允许跨进程恢复原执行，重新评估节点身份和关闭证据。若产品要求混部不同版本，先明确消费者、版本范围、升级顺序与退出条件，再评估私有通信的协商和兼容成本。若同一目录版本可以绑定多个连接器实现，重新评估句柄与实现的绑定规则。
