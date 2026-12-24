---
id: ADR-0381
title: "Announce worker shutdown before draining"
domain: [runtime-role, cluster-membership]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0121
    scope: "Signal-only shutdown authority for workers, and the audit and exact target identity required before any remote drain"
    link: "ADR-0121-frontend-serving-lifecycle-and-admission-drain.md"
  - id: ADR-0295
    scope: "The draining value of system.runtime.nodes.state"
    link: "ADR-0295-admit-native-backends-by-release-version.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-24 remote worker shutdown aligned with Trino 484"
code-anchors:
  - "novarocks/worker/src/drain.rs (WorkerServingState, WorkerShutdownHandle)"
  - "novarocks/http-access/src/node_info.rs (NodeInfoLifecycle::routes)"
  - "novarocks/server/http-security/src/auth.rs (IdentityUse::ManagementWrite)"
  - "novarocks-server/library/src/roles/worker/graceful_shutdown.rs (wait)"
  - "novarocks-server/library/src/roles/worker.rs (supervise)"
---

## 问题

缩容或更换 worker 时，怎样让它离开新查询的放置，又不影响正在运行的查询？谁有权通过网络触发这件事？

## 背景与执行事实

| 事实 | 含义 |
|---|---|
| worker 的排空会让新的创建头返回 `Gone`，并中止尚未关闭的节点执行 | 排空适合尽快停机，不能用来等查询跑完 |
| FE 在规划后才向各 worker 发送创建请求，心跳之间看到的状态可能已经过期 | 公布下线后，仍会有合法的新工作到达 |
| 心跳只区分 Ready 和 Draining，FE 对 Draining 的处理就是停止放置，已有执行照常推进 | 不需要新的线路状态 |
| 一次节点执行可能包含多个 Stage 的 Task，后续 Task 会在下线公布之后才创建 | 停止接收的判断不能只看是否为新 Task |
| 系统信息的读写权限已经分开，内置默认策略拒绝写入 | 不需要新的授权配置 |

Trino 484 用 `PUT /v1/info/state` 触发平滑下线。worker 先等一个宽限期，再等任务结束，再等一个宽限期，然后退出。请求与管理读走同一个身份入口，另查写权限。官方 Helm chart 依赖这个接口和 `shutdown.grace-period`。

## 考虑过的选项

- **收到请求就排空，设计否决。** 与 SIGTERM 相同，在途查询会失败，只比发信号多了远程调用。
- **先公布，等工作结束后再排空，采纳。** 与 Trino 的行为和配置一致。FE 放置、心跳和停机流程都不用改。
- **可以恢复的 `DRAINING`，待评估。** Trino 支持从 `DRAINING` 回到 `ACTIVE`。NovaRocks 还需要让 FE 恢复调度，目前没有使用方。
- **管理写必须使用 HTTPS 和真实凭据，设计否决。** 比 Trino 严。允许自报用户名的集群本来就允许自报身份执行 SQL 和取消查询，单独收紧这一个接口收益有限，却让官方 chart 和每个节点的脚本都要另配证书和密码。
- **只放行来自本机的自报请求，设计否决。** TLS 代理和 sidecar 转发的请求也显示为本机来源，这个判断不可靠。

## 裁决

1. **公布与排空分开。** `ShuttingDown` 只表示不要再向本节点放置新查询。它对外公布为 `SHUTTING_DOWN`，心跳报告为 Draining。worker 在这个状态下仍接收创建头、Task 和控制请求。只有停机流程能进入 `Draining` 并触发 [ADR-0378](ADR-0378-run-worker-node-executions-with-one-writer.md) 的排空。新增判断时先分清是在问“是否还应放置”还是“是否还接收工作”。
2. **远程下线最终走同一条停机路径。** 监督任务依次等待宽限期、本地工作退出、宽限期，然后发出与 SIGTERM 相同的角色停止请求。等待工作不设上限，由编排器的终止期限约束。宽限期默认 2 分钟，与 Trino 相同。
3. **信号优先。** 等待途中收到 SIGTERM 时立即按原规则停机。共享服务故障也不等待宽限期。
4. **管理写与管理读共用身份选择。** 固定管理用户、认证方法、HTTP 自报、用户映射和冒充检查都相同，最后查系统信息的写权限。读和写互不包含。认证和授权先于就绪判断和正文解析。
5. **只有 worker 可以远程下线。** coordinator 对同一请求返回 500，继续由信号触发 ADR-0121 的排空。单向的 `ShuttingDown` 不能撤回，重复请求返回成功且不重新计时。
6. `system.runtime.nodes` 把心跳中的 Draining 显示为 `shutting_down`，与 Trino 的取值一致。

ADR-0121 要求远程排空前先有审计和精确目标身份。对 worker 不再要求这两项，与 Trino 一致。该 ADR 对 FE 准入、排空和期限的规则继续有效。

## 接受的妥协（诚实记录）

- 允许 HTTP 自报时，能访问 worker 端口并知道有写权限的用户名的人，就能让它下线。给固定管理用户写权限后，连用户名都不需要。只能靠网络隔离和授权配置来限制。
- 请求不带目标进程身份。响应丢失后重试时，如果同一地址已经换成新进程，新进程也会下线。
- 节点执行要等 FE 关闭才算结束，所以第二个宽限期的作用比在 Trino 中小。保留它是为了与 Trino 的文档和期限计算一致，代价是默认多等 2 分钟。
- all-in-one 中的 worker 下线后，整个进程按“角色意外停止”失败退出。它只用于测试，没有增加特殊处理。

## 何时重新评估

- 需要让节点暂停接收后恢复调度，例如滚动维护时保留进程；
- FE 能在心跳之外及时得知节点下线，第一个宽限期可以缩短；
- coordinator 需要远程下线；
- 出现误下线新进程的实际事故，或部署方要求下线操作带审计记录。
