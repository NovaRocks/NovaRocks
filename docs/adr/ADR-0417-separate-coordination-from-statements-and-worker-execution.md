---
id: ADR-0417
title: "Separate coordination from statements and worker execution"
domain: [crate-boundary, distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0144
    scope: "Only the placement of distributed execution coordination inside Query Application in rule 2. Keep all other ownership and dependency rules."
    link: "ADR-0144-application-domains-follow-stable-ownership-seams.md"
related:
  - "ADR-0190-dependency-direction-by-structure-and-review.md"
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
  - "ADR-0378-run-worker-node-executions-with-one-writer.md"
  - "ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md"
  - "ADR-0406-settle-http-results-on-the-original-statement-and-drive-commands-independently.md"
  - "ADR-0414-own-statement-admission-delivery-and-execution-separately.md"
  - "ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 distributed coordination and execution ownership"
code-anchors:
  - "novarocks/coordination/host/src/runtime/running.rs (Running)"
  - "novarocks/coordination/host/src/execution/runtime_registry.rs"
  - "novarocks/coordination/host/src/cluster_memory/manager.rs (Manager)"
  - "novarocks/server/coordinator/src/coordination/bindings.rs (Coordinator)"
  - "novarocks/server/coordinator/src/server.rs (wait_for_delivery)"
  - "novarocks/query/statement-context/src/deadlines.rs (StatementContext)"
  - "novarocks/coordination/worker/src/coordination/directory.rs (Directory)"
  - "novarocks/coordination/worker/src/coordination/ports.rs (NodeTaskJobs)"
  - "novarocks/execution/worker/src/data.rs (NodeData)"
  - "novarocks/server/worker/src/worker_application.rs"
---

## 问题

如何让同一语句的多段执行独立退出，同时保留发布与交付所需的原始身份和资源？

## 背景与执行事实

一次聚合物化视图刷新会先发布私有状态表，再计算并发布结果表。两段执行有不同的身份、Task 和节点关闭操作，却共用原语句的一份许可。第一段停止计算后，仍可能有读者保留响应，第二段也可能还没开始。此时关闭执行入口，已经提交状态表的语句就失去了继续发布结果的机会。

Worker 也有相似的边界。Task 退出后，对端仍可按协议重读已保留的数据。若读请求需要从执行内核重新查找已退出的 Task，或者从另一份节点登记获取数据，重放和关闭就可能看到不同的事实。

## 考虑过的选项

- **保留语句包内的执行监督。** 这能减少跨包接口，但每段执行仍会依赖 SQL 和产品准备，也很难独立表达语句准入和执行停收的不同时间。因依赖方向否决。
- **将节点数据交给 RPC 单独登记。** 请求处理时能直接找到通道，但关闭回执与保留数据分属两个目录，必须额外协调更替与退休。因双重登记否决。
- **由角色绑定执行端口。** 协调层按身份和事实推进协议，具体实现与资源由角色提供。增加显式参数和跨包测试成本，采用此方案。

## 裁决

1. **语句与执行分开受理。** `novarocks-query` 负责原语句首因、业务结算和后台工作，调用 `novarocks-query-admission` 取得许可，调用 `novarocks-query-results` 保管结果窗口。`novarocks-statement-context` 提供双方共用的语句上下文、期限、取消与用量读写端。`novarocks-coordination` 负责每段执行的登记、放置、安装、单写者、监督、交付和原作业退出。写者保管逻辑执行与尝试两个纯核心。登记提交成功后，在登记锁外、放行激活前把真实执行身份交给持有原许可的语句决定。许可归还后迟到通知无权重新关联。
2. **FE 组合具体实现。** `novarocks-coordinator` 提供语句观察、Connector 作业、反馈、发布、失效接续与 RPC 实现。协调包只依赖其所需的端口和事实。RPC 负责计长、编码和一次调用，写者按同一份计长结果组织批次并决定重试。成员和集群内存管理各自推进。样本按原成员版本保留，重新登记清除旧样本。执行注册表只交出仍可取消的候选，语句在原决定处核对资格。旧执行的样本不能取消同一许可下的新执行。
3. **交付与业务结论分别确定。** Root 只确认已经交出的前缀，遇到暂时失败重取同一段。成功 End 或内部结果已被接受后，监督接续读取原交付记录，避免重复交付。内部消费者按原图及各类来源应用尝试包中的完成规则。写入发布、精确计数和成功封定仍由原业务方决定。诊断收集和残余清理保留原期限与原错误。
4. **Worker 只登记一次。** `novarocks-worker` 接管节点和 Task，决定安装、授权、封口、重放与退休。`novarocks-worker-execution` 在同一次接管提供节点数据实例，管理执行作业、Connector 运行时、Root、Exchange 和过滤器。`novarocks-worker-server` 装配两个实现与 Worker RPC，注入对等发送。启动前撤回要归还原料，已启动要收取作业退出。正常关闭以已接管的流前缀为准，之后的失败可中断端点，不能改写已确定的节点回执。
5. **保留原语句的排空窗口。** Draining 关闭新业务准入，已授予的请求仍能领取许可、安装后续执行。HTTP 在原业务撤销登记前公布首次终页等待。合法 GET、HEAD 和页重放更新客户端活动，后台进度不更新。已交出首次终页、明确放弃或客户端闲置后结束该等待。语句与交付均已结束就提前进入清理。到期先取消仍可取消的业务，向在等的请求交出立即可用的原页或取消结果。已封定成功只差统计时中断 HTTP 等待，保留成功和外部效果。必要服务失效直接进入失败清理。Stopping 才停收执行，所有清理共用剩余期限。

## 接受的妥协与兼容范围

具体角色需要显式绑定端口，涉及真实网络和原语句的测试也需要在角色侧组装。换来的边界可以通过 Cargo 生产依赖和真实装配分别核对。共同使用的身份、操作与回执仍是被动事实。

本裁决仅调整 ADR-0144 第 2 条中 FE 分布式执行协调的归属。保留现有 SQL、Trino HTTP、节点协议、编号、外部存储与同版角色互操作约定。内部路径随迁移更新。

## 何时重新评估

若将来需要跨语句接管执行、持久化重放或独立升级角色，应重新评估登记寿命与交付责任。
