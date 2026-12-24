---
id: ADR-0295
title: "Admit native backends by release version"
domain: [cluster-membership, distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0309
    scope: "Retention of the execution codec revision and physical package contract revision"
    link: "ADR-0309-scope-native-execution-formats-to-the-release.md"
  - id: ADR-0381
    scope: "The draining value of system.runtime.nodes.state"
    link: "ADR-0381-announce-worker-shutdown-before-draining.md"
partially-supersedes:
  - id: ADR-0124
    scope: "Compatibility derivation, compatibility islands, ingress identity comparison, mismatch replanning, and island readiness"
    link: "ADR-0124-native-compatibility-islands-and-ingress-admission.md"
  - id: ADR-0185
    scope: "Use of interpreter and pure catalogue digests in the native compatibility identity"
    link: "ADR-0185-compiled-packages-are-the-sole-static-plan-path.md"
date: 2026-12-03
provenance:
  - "discussion: 2026-12-03 native node version admission and deployment cutover"
code-anchors:
  - "novarocks/execution-contract/src/membership.rs (NodeVersion)"
  - "novarocks/frontend-application/src/topology.rs (ClusterBackendService)"
  - "novarocks/proto-codec/src/membership.rs (BackendProcessDescriptor::parse_for_version)"
  - "novarocks/native-adapter/src/worker_node_ingress.rs (WorkerNodeTaskIngress)"
  - "novarocks-server/library/src/command.rs (build_information_value)"
---

## 问题

FE 怎样判断一个自注册 BE 能否承接本集群的工作，运维又怎样安全地切换发布版本？

## 背景与执行事实

NovaRocks 是湖上计算引擎。外部 orchestrator 管理节点、部署和客户端路由。FE 从已认证的 announce、精确 heartbeat 和角色本地 catalog 清单重建成员观察。Worker 依据准确的进程与 Participation 身份接收工作。

| 边界 | 使用的事实 |
| --- | --- |
| Server 装配 | 薄 CLI 的构建短版本产生一个非空、不可变的 `NodeVersion`。`--build-info.node_version`、各角色和成员描述共用这份发布版本。构建身份和 Cargo 版本各自用于诊断。 |
| FE 成员 | 认证、公共描述、heartbeat 和能力验证先成立。版本完整字节相等的进程才核对 catalog 承诺、获取清单并竞争端点所有权。错版留在管理面与日志。 |
| FE 调度与查询 | 实际可放置进程和端点集合变化才推进拓扑修订并通知调度者。`system.runtime.nodes` 显示版本已确认相符的 BE，并保留它们的 active、draining 或 inactive 状态。 |
| BE 操作与 Exchange | Worker 用准确 `BackendProcessId` 防止端点替换后的参与建立。Exchange 独立验证路由及参与身份，未知路由在解释载荷前拒绝。 |

## 考虑过的选项

- **由契约摘要和 epoch 派生身份。设计否决。** 它可以支持变更较小的构建滚动混跑。派生范围之外的语义变化依赖人工更新 epoch，漏更新会让不同语义参与同一个查询。
- **比较完整构建内容。设计否决。** 它可以进一步区分同源构建的本地修改。生产发布能够约束标签唯一性，开发工具可以约束每次启动使用同一个程序，这两种情形均已有明确的 owner。
- **对比发布版本。采用。** 与 Trino Coordinator 的节点管理一致，按整个版本串决定后续调度资格，发布方负责标签唯一性。
- **版本范围、协商及 BE 二次比较。设计否决。** 部署采用整组重启或外部蓝绿。BE 已按准确进程身份围栏旧端点路由，版本比较集中在 FE 成员所有者。

## 裁决

1. **发布版本唯一。** 生产发布用一个标签对应一份发布内容。FE 比较完整文本，各观察面保留原字节。缺失或空值的成员版本在解码时拒绝。
2. **放置归 FE。** 只有已认证且精确核实的同版本 BE 可进入 catalog 验证。错版在 `/v1/frontend/backends` 及进入错版状态的告警中可诊断。管理变化独立于放置修订。已有 attempt 继续由原生命周期、控制、传输和准确进程替换证据决定。
3. **集群就绪。** `/readyz` 报告 FE 基础就绪。`/cluster-readyz` 还要求至少一个可放置 BE。SQL 和版本诊断使用同一已核实成员来源。
4. **参与建立核对进程。** 两个参与建立请求沿原 admission、票据期限和重放规则交给 Worker。请求进程身份已替换时返回 `IdentityMismatch`。独立的 Exchange 路由核对沿原契约执行。
5. **升级以部署为单位。** 整体重启时替换所有角色。蓝绿部署分别配置发现端点和部署共享秘密，依次完成目标集群就绪、外部激活且可路由、停止向原部署发新查询、在原 FE 完成其已提交查询并关停。
6. **旧 epoch 条款的适用范围。** 历史 ADR 中要求 bump epoch 或改变兼容身份的部署规则到此结束。各契约自己的 wire、格式修订、冻结、解码、运行时校验和真实执行证据继续沿各自 ADR。静态计划的唯一 compiled package 路径及 interpreter/pure 目录自报继续由 ADR-0185 和 ADR-0285 规定。

## 接受的妥协（诚实记录）

同一个开发提交的不同未提交修改可能产生相同版本串。同一集群的开发和测试启动统一从一个实际 Server 程序取版本和能力。生产由发布过程控制标签复用。升级停机时间由整组重启或外部蓝绿的额外部署容量承担。

## 何时重新评估

若产品明确承诺单部署里的混版执行，需要另行裁决可判定的跨版本语义、发布矩阵、控制与数据面约束和独立的资格证据。对版本来源或标签编码的调整沿同一比较与发布规则取证。
