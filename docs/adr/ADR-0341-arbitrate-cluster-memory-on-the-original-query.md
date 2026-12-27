---
id: ADR-0341
title: "Arbitrate cluster memory on the original query"
domain: [memory-governance, runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 cluster memory limits and pressure arbitration"
code-anchors:
  - "novarocks/resource/memory/src/query_pool.rs (LocalMemoryManager::worker_snapshot)"
  - "novarocks/server/coordinator/src/cluster_memory/manager.rs (Sampler)"
  - "novarocks/server/coordinator/src/cluster_memory/policy.rs (arbitrate)"
  - "novarocks/query/statements/src/coordination/runtime_registry/memory.rs (request_memory_failure)"
---

## 问题

协调者怎样从异步、可能缺失的节点池读数决定终止哪个查询，并保留原语句已经产生的效果？

## 背景与执行事实

Worker 以 QueryId 合并多个 Task、重叠尝试和查询直接持有的作用域。增长先计入查询余额，真实分配抵扣增长，覆盖部分只计一次。最后一个查询引用消失后，晚释金额仍可留在池内。节点已计、容量、残留和各查询有符号余额分别读取，采样期间可并发退款。当前没有可撤销内存，用户和总量用同一份余额比较两个独立阈值。

FE 以 WorkerProcessId 和连续登记期识别读数。版本相符、登记有效且处于 Active 或 Draining 的进程才能贡献余额。后者仍可能持有原查询。一次语句可依次运行多段逻辑计算，注册代次随段切换。原句 Root 决定是否接受取消，逻辑执行决定最终失败，HTTP 历史和回放各有寿命。

## 考虑过的选项

- **采用周期聚合。** 沿 Trino 484 的节点内存客户端和集群管理器，按秒汇总，单次读取共用 10 秒总期限。等待上一目标释放时沿用一分钟泄漏观察。额外要求有可干预的新满池读数，避免长期缺测时重复按同一次压力终止查询。代价是可能多等一轮。
- **设计否决，借用可放置节点或历史页作为真值。** 部署简单，但排空会使仍在用内存的进程消失，历史淘汰会抹去上一目标的结论。按地址继承余额也会将旧进程的负担转给替代者。
- **设计否决，收到一份报告就立即选目标。** 提前响应单节点压力会越过同轮其他节点上的全局越限。先从 FE 账面扣掉请求终止的金额还会掩盖残留。
- **成本否决，逐次分配向 FE 申请。** 可以更快约束峰值，代价是把远端可用性和额度归还引入节点热路径。节点池已有本地拒绝和实际退款机制。

## 裁决

1. **一轮一个版本。** 每进程最多一次在途读取。使用原 Control 连接、调用方身份和双方响应上限。连接等待到最终状态共用期限。到期先记失败，迟到无效。每轮合并一次，有变化才发布。成员撤销立即过滤，即使订阅版本未变也须重算。后继资源组可以订阅同一视图，不能从中取得分配许可。
2. **上限优先。** 对最近结果成功的当前节点，先将各节点每个负余额按零贡献，再宽位求和。比较原语句冻结的部署与会话较小值。严格大于才越限，先用户后总量。逐一请求所有越限查询，任一新获准就跳过整轮压力选择。等待前一目标时继续检查上限。
3. **触发与排名分开。** 已计达到容量且本轮新报成功的节点上须有开放查询的正余额。默认累计所有可用满池的正余额，全局策略累计所有可用池。选正分最高者，平分按完整 QueryId 升序。提交前复核成员、原注册与语句代次，失效不递补。
4. **结束与释放分开。** 仅跟踪新获准的一个压力目标。原逻辑结论交付前撤销候选。其他业务结论或无结论的监督接管解除等待。压力失败从业务结论时刻开始计时，当前成员最近成功值仍有正余额时等到严格超过 60 秒再报疑似泄漏并解除等待。只剩残留即可提前解除。FE 不退款。下一次选择仍须新压力。
5. **原结果和累计效果。** 越限使用 131073，压力使用 131076。保留先到的其他失败和原页。写入、统计、物化视图后继计算沿原语句取消。已提交或提交未知时保留外部效果并去掉重试提示。请求、逻辑失败和客户端可见结果分别观测。查询身份只进授权诊断或日志，指标使用固定分类。

相关约定见 [ADR-0217](ADR-0217-sole-trino-entry-and-application-owned-completion.md)、[ADR-0237](ADR-0237-pure-logical-execution-and-original-host-custody.md)、[ADR-0310](ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md)、[ADR-0312](ADR-0312-observe-query-details-from-the-original-statement.md)、[ADR-0318](ADR-0318-account-worker-memory-by-trino-query-hierarchy.md)、[ADR-0324](ADR-0324-separate-observation-markers-from-development-controls.md)、[ADR-0328](ADR-0328-isolate-frontend-control-sends-and-observation-connections.md)、[ADR-0329](ADR-0329-start-each-logical-execution-at-most-once.md)、[ADR-0333](ADR-0333-verify-materialized-view-refreshes-within-the-statement.md)、[ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md)。

## 接受的妥协（诚实记录）

短峰值可能落在两次读取之间，集群限制只能对观测到的余额生效。最近失败的进程退出比较，等待目标释放仍沿用它的最后成功值。只剩残留或读数过大时，持续压力可能无法通过集群选择缓解。可选的节点兜底诊断只能在核心报告完整容纳之后加入，空间不足时整组省略并保留本地诊断。

## 何时重新评估

若引入可撤销内存或 Task 重试，重新核对两个上限的计量域和目标粒度。若峰值持续短于采样周期并造成可重复的资源故障，再比较预先分配额度和节点背压的成本。若观察到高并发导致持续尺寸拒绝，先核对双方配置和核心编码峰值，再评估分段传输的完整性与代价。
