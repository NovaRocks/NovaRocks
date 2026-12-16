---
id: ADR-0310
title: "Workers register addresses and coordinators pull membership"
domain: [cluster-membership, runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0335
    scope: "Cluster management schema 7 and same-version Root support. Preserve worker registration, identity and expiry."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
  - {id: ADR-0334, link: "ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md", scope: "Announcement TLS trust and forwarding in rule 4"}
  - id: ADR-0329
    scope: "Only the cluster diagnostics schema version changes from 5 to 6. Worker identity, registration and placement remain active."
    link: "ADR-0329-start-each-logical-execution-at-most-once.md"
partially-supersedes:
  - {id: ADR-0111, scope: "Push-based descriptor registration and announce leases"}
  - {id: ADR-0112, scope: "Inbound coordinator RPC, frontend_endpoint, and announce transport"}
date: 2026-12-07
provenance:
  - "discussion: 2026-12-07, HTTP worker registration and coordinator pull"
code-anchors:
  - "novarocks/native-adapter/src/backend_announce.rs (BackendAnnounceSupervisor)"
  - "novarocks/server/coordinator/src/worker_announce.rs (routes)"
  - "novarocks/server/coordinator/src/topology.rs (ClusterBackendService)"
  - "novarocks/server/coordinator/src/rpc/data_runtime.rs (CoordinatorDataRuntime)"
---

## 问题

worker 如何加入 coordinator，coordinator 又凭什么决定某个地址上的进程可以承接新查询？

## 背景与执行事实

外部 orchestrator 管理 worker 的期望生命周期。每次启动铸造一个 UUIDv7 进程身份。角色目录经同一个准备过程供启动和预览消费，all-in-one 同样使用两份普通目录及实际网络入口。

| 事实 | 作者与寿命 |
| --- | --- |
| 加入意图 | worker 向 `discovery.uri` 的每个入口公告自己的 Control 地址。主 HTTP 监听验证绑定 worker 身份的部署 JWT 后登记 30 秒。 |
| 新放置资格 | coordinator 从每个登记地址拉取身份、不可变描述符和动态状态，并以准确进程与摘要核实所需 catalog 清单。 |
| 准确替换 | 同一登记代内首次核实继任者时发布。绑定原代的在途 attempt 持有首个继任者证据直至实际退出。 |
| 配置与诊断 | workers schema 4 按 Control 地址显示登记、公告者、拉取身份及资格，并报告同名安装冲突。cluster schema 5 同时公布本机安装名与进程 UUID。SQL 节点行使用安装名。 |

## 考虑过的选项

- **RPC 推送描述符和续租（设计否决）。** worker 负责结论所需的部分事实，coordinator 再拉取验证，部署须同时保留 coordinator 的入站 RPC 和发往该端口的配置信息。地址公告只需加入意图，描述符和健康可以由同一轮 coordinator 拉取提供。
- **由拉取延长地址登记（设计否决）。** 减少对公告链路可用性的依赖。worker 改投另一入口后，旧 coordinator 仍能因 RPC 连通长期保留该地址。
- **主 HTTP 接收认证地址公告，coordinator 主动拉取（采纳）。** 采用 Trino 的公告登记和主动拉取结构，保留 NovaRocks 的精确进程围栏、发布版本和 catalog 放置条件。

## 裁决

1. **登记只表达加入意图。** worker 在心跳可用时立即公告，随后每 5 秒按入口独立发送。请求用裸 JWT 的 `X-NovaRocks-Internal-Bearer` 专头认证。只有有效公告能刷新 30 秒登记。公告方进程 ID 用于诊断。数据与控制 RPC 监听由 worker 持有，分别缺省 9080 和 9081。
2. **拉取拥有放置结论。** coordinator 按控制地址核对部署和描述符。Heartbeat 首次探测无预期进程 ID，在不可变描述符取得 worker 的安装名与进程 ID。同版应答须带有效安装名，已识别异版可暂缺安装名且不能参与放置。manifest、Task 和 Participation 仍要求精确进程。新成员 RPC 优先沿 coordinator 向 worker 拉取的方向扩展。
3. **替换在登记代内单向推进。** 当前进程被确认替换后进入该行的退休集合，旧地址通道代次与旧进程通道失效。后续新探测得到任何退休身份只更新诊断。登记过期释放行及其退休集合。正在运行的 attempt 继续读取被冻结的原代替换事实，单独过期只撤销新放置。
4. **HTTPS 入口显式可信。** RPC 采用 `automatic` 或 `pem` 时公告入口全用 HTTPS。worker 校验系统根与主机名，显式 `SSL_CERT_FILE` 或 `SSL_CERT_DIR` 所选集合有加载或导入失败时停用受影响的 HTTPS 客户端。两变量作用于整个 worker 进程，未来采用原生根的 Iceberg 或 S3 客户端也可能继承同一来源。HTTP 公告不跟随重定向或环境代理。受信反代可承接 TLS 和路径前缀，附加转发头时 coordinator 的主监听明确选择 `IGNORE`。

数据地址重用后，旧状态订阅的连接可能在 Control 拉取完成前重连到继任者。worker 在查询本地 Participation 前核对订阅中的目标进程。目标不同即以 `FAILED_PRECONDITION` 和应答进程的 `WorkerProcessId` 结构化详情拒绝。coordinator 保管原拒绝并退役发出该请求的准确通道代次，继任者的通道继续有效。原 attempt 按可恢复的传输失败处理此次拒绝，成员替换仍由 Control 拉取确认。

## 接受的妥协（诚实记录）

只中断公告时，即使本机 SQL 和 worker RPC 正常，最后成功登记满 30 秒也会失去放置资格。部署方因此需要让公告直达 coordinator，或者使用与 coordinator 同步恢复的高可用代理。换代退休集合随一个登记代内真实替换次数增长，它的寿命由登记行控制。

## 何时重新评估

- 需要多 active coordinator 时，先定义调度和查询归属的 fencing。
- 需要为不同 HTTP 客户端隔离信任根时，按实际隔离需求设计用途专用根来源。
- 部署方需要限制持共享秘密的节点只能登记地址时，重新定义公告令牌的受众、RPC 拒绝规则和传输要求。
