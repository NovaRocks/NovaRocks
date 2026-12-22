---
id: ADR-0353
title: "Separate Worker RPC transport from role policy and local execution"
domain: [backend-architecture]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - {id: ADR-0365, link: "ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md", scope: "Root metadata prepayment in rule 4. Preserve real send positions and delivery custody."}
partially-supersedes:
  - id: ADR-0091
    scope: "Separate the wire adapter and listener from the execution host. Preserve domain ownership."
    link: "ADR-0091-backend-domain-owned-module-layout.md"
  - id: ADR-0297
    scope: "Switch internal RPC paths to WorkerService. Preserve role configuration and naming rules."
    link: "ADR-0297-name-engine-concepts-by-responsibility.md"
date: 2026-12-19
provenance:
  - "discussion: 2026-12-19 Worker service endpoints and role-local execution"
code-anchors:
  - "idl/novarocks/service.proto (WorkerService)"
  - "novarocks/rpc/codec/src/rpc.rs (RPC_METHODS)"
  - "novarocks/rpc/worker/src/rpc_server.rs (RpcListener)"
  - "novarocks/server/worker/src/worker_application.rs (WorkerServerConfig)"
  - "novarocks/worker/src/host.rs (TaskExecutionHost)"
---

## 问题

一次远端创建可能已经在 Worker 生效，回复却在传输中丢失。谁有权重发，谁保证只准备一次，如何让执行代码也能向其他 Worker 发送数据？

## 背景与执行事实

Coordinator 通过 HTTP 接收 Worker 公告，再向公告的 Control 地址发起心跳。两个监听端点属于同一个 Worker 进程。进程身份、目录和资格决定能否放置新的工作。已经提交的工作仍然绑定原进程和原执行身份。版本准入见 ADR-0295。

| 边界 | 保管的事实和决定 |
|---|---|
| Coordinator 与协调核心 | 原操作、预算、已应用前缀、是否重放或中止 |
| coordinator-rpc | 一次远端操作、实际连接代次、提交与响应事实、订阅流位 |
| rpc-transport | 唯一的 Tonic 接口生成、拨号、通道和流的实际寿命。各角色分别创建实例 |
| worker-rpc | 监听、鉴权、路由、整批预检、原位置回执、对等收发与 Root 发送守卫 |
| worker | NodeExecution 和 Task 接管、重放、关闭、原结果通道的读取授权 |
| worker-execution | 共享材料安装、编译与绑定、运行时过滤器参与者、Root 生产 |
| worker-server | 在同一 Worker 上连接执行与网络端口，持有公告、指标、启动与关闭 |

`proto` 生成消息和描述集。`rpc-codec` 定义方法分类和内部记录格式。统计和写入提交的游标在 BE 逐步生成字节，FE 将跨段记录组装后才交给领域消费者。传输完成、执行安装、领域成功各有独立证据。

## 考虑过的选项

- **只共用生成客户端，保留角色内的直接调用。设计否决。** 改动小，但业务执行者仍需理解通道失效、消息布局和 Tonic 的错误表示，无法独立构建本地执行。
- **让 RPC 库负责远端 Task 的自动重试。设计否决。** 调用方变得简单，但连接错误无法决定此前一次提交是否生效，也无法替原操作处理迟到的回执。
- **按监听端点拆成两个服务。成本否决。** 可按服务配置上限，却仍需在 Data 内区分普通请求、控制尺寸请求、状态订阅和 Root 的响应寿命。保留一个方法表便于审查调用与注册的对应关系。
- **一个服务、逐方法路由、角色按端口组合。采用。** 接口按接收方命名，发起方只依赖它需要的能力。入站代码可调用本地执行服务，反向发送由组合层注入。

## 裁决

1. **精确注册。** 同版 FE、BE 和工具使用 `/novarocks.WorkerService/<method>`。从 `RPC_METHODS` 给 Control 注册心跳、单页清单、内存报告和控制 Apply，给 Data 注册其余十一项。两条服务端流分别传递 Task 状态与 Exchange 授予。保留外层认证，错域在读取正文和取得流位前拒绝。本条替代 ADR-0297 对内部路径的保留要求。现有配置拼写继续有效。服务切换不保留别名或兼容路由。
2. **一次调用。** FE 在原期限内等待就绪，再物化请求，调用时同步记录提交。后次未发不能抹去前次未知效果。只淘汰实际使用的通道代次。状态流断开后按已完整应用的前缀续接。
3. **原身份接管。** BE 先验证整批，再处理共享创建头和各项操作。只有赢得接管的创建可以触发准备。重放返回原事实。运行时过滤器的本地更新和对等投递查找同一个参与者。
4. **按实际读取预留。** Root 读取者将自身元数据与实际传输元数据受检相加，在应用累计 ACK 前一次预留。失败不推进 ACK，数据与发送守卫各自随最后引用释放。通道只记录真实占用和位置。
5. **按角色装配。** 本条替代 ADR-0091 对 wire 适配器与执行宿主同包相邻的要求，保留其单一业务所有者原则。只有顶层 Server 同时组合两侧。节点管理接收已准备的 HTTP 证书，报告只可收紧的截止点和累计失败。具体角色保留终止状态，监督器按角色读取实时活动。

## 接受的妥协（诚实记录）

一次操作在 FE 宿主和网络接口之间多一层类型转换。它让原身份、回报位置和重发策略能继续由协调方持有。精确路径也没有让每个方法自动获得独立的帧上限。端点级 Tonic 限制、完整帧后的结构检查与普通入口等待仍需分别审查。服务路径切换要求客户端、服务端和工具一起更新。

## 何时重新评估

- Control 与 Data 需要独立发布、权限域或不同接收进程时，重新评估服务拆分。
- 若开始支持混版部署，先明确版本范围、升级顺序和在途操作的归属，再决定协议演进方式。
- 当 FE 也要发起对等数据传输，或传输层提供逐方法的帧预留前检查时，重新评估共享实现的范围，保留原操作和读取授权的归属。
