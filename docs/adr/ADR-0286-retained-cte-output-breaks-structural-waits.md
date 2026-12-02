---
id: ADR-0286
title: "Retained CTE output breaks structural waits"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0002
    scope: "Shared CTE sides that require producer-owned retained output to break a structural wait"
    link: "ADR-0002-multicast-coupled-backpressure.md"
  - id: ADR-0209
    scope: "Structural analysis of a retained CTE sender and production boundary"
    link: "ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md"
  - id: ADR-0269
    scope: "CTE multicast branches that need independent producer-owned retention"
    link: "ADR-0269-cte-multicast-freezes-exact-branches.md"
date: 2026-11-30
provenance:
  - "discussion: 2026-11-30 producer-owned CTE retention and independent branch completion"
code-anchors:
  - "novarocks/physical-plan/src/wait_graph.rs (WaitGraph::resolve_cte_waits_observed)"
  - "novarocks/sql/src/planner/distributed/build/wait_graph.rs (RetainedCteChoices)"
  - "novarocks/local-compiler/src/stream_sink.rs (plan_multicast_output)"
  - "novarocks/execution/src/exec/operators/cte_retained.rs (RetainedLane)"
  - "novarocks/execution/src/exec/operators/compiled_multicast.rs (RetainedMulticast)"
---

## 问题

共享 CTE 怎样在分支存在输入先后约束时完成发送，同时保留有界接收、共享求值及原查询资源上限？

## 背景与执行事实

[ADR-0209](ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md) 定义受领端授予和唯一结构等待图，
其第 6 个选项把解耦输出留给后续实现。[ADR-0269](ADR-0269-cte-multicast-freezes-exact-branches.md) 按准确边绑定目的地、
投影、分区、撤回及发送义务。上述协议与 [ADR-0282](ADR-0282-be-query-memory-is-decided-by-the-original-work.md) 的
原 Work 共同约束生产侧留存。以 hash join 为例，探测方必须等待构建数据和 End。探测侧停止授予后，全耦合的
生产 Task 也会停产，构建侧无法送完。该环来自输入门控和发送授予的组合。

## 考虑过的选项

1. **保持全耦合。设计否决。** 只用耦合反压无法运行真实结构环。无环分支继续使用耦合发送。
2. **为每个引用重新计算 CTE。设计否决。** 重算会丢失同一执行尝试中的共享求值与共同载荷生命周期。
3. **让选定分支独立发送。采用。** 生产 Task 只保存这些分支实际需要的列，原发送、Work 和退出协议继续负责各自义务。

## 裁决

1. **先证明有环，再冻结准确边。** 原等待图先处理可降级 RF，然后固定初始 SCC。按每条纯数据闭合见证内的实际
   CTE 反压和门控优先级选边。SQL 只有在同级候选均有可信、可比的行数与新增宽度时比较预计字节，余下按 EdgeId。
   移除准确耦合原因时保留发送、生产封尾、原数据完成与平行依赖。逆序恢复逐边检查整个原始分量，最终物理计划
   从冻结切口重建等待图并独立核对。
2. **一份紧凑输入与准确分支映射。** LocalCompiler 从选中切口取投影和分区所需的原根位置并集。每个实际生产 driver
   每批建一份送留存的不可变视图。每个留存分支保有独立游标及 wire 输出映射，重复输出逐 occurrence 保留。零列批
   保留原行数。兼容身份通过计划契约修订硬切。
3. **实际发送与 End 各自完成。** 留存读者按原 root DOP 加入同一个 Task DriverBatch。Source 下一次正常被拉取时，
   才确认上次已被相邻 sender 接管的批次。发送者独立履行该分支的授予、重放、末序号和 End。原 Task 汇合所有
   driver 及实际发送退出。
4. **可见前裁决，退出期间继续释放。** 生产保留、目录和游标按真实存储计入原 Work。每次交付在可见前沿原 Work
   安全点裁决。拒绝保留原前缀与首因。普通撤回、取消和失败都沿原 Task 的退出责任分轮在锁外析构。已经交给 sender
   或 RPC 的最后别名保留其原作者。条目摘下、backing 末次释放及 Work 结清分别观察。

## 接受的妥协（诚实记录）

需要留存的分支可能耗尽查询在当前 BE 的有效 Work 上限。准确的工作负载拒绝沿原资源结果返回。规划期宽度估计
决定选边顺序，实际留存仍服从 backing 的原分配、可共享性与最后使用者。现有 CTE 分区和读取类型准入继续适用。

## 何时重新评估

- CTE 获得可以分区落盘并恢复同一游标语义的执行能力时，核对原 Work、物理退出及 wire 重放的归属。
- 新算子引入输入优先级或新的阶段边界时，在共享等待图记录其实际门控和吸收行为。
