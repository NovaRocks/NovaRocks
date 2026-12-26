---
id: ADR-0409
title: "Control memory tests at original work boundaries"
domain: [test-capabilities, memory-governance]
status: active
supersedes: []
superseded-by: null
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26, deterministic memory pressure and separate physical evidence"
code-anchors:
  - "novarocks/observation/dev-controls/src/memory.rs (ProbeControl)"
  - "novarocks/server/coordinator/src/cluster_memory/manager/probes.rs (Probes)"
  - "novarocks/execution/worker/src/memory_test_control.rs (RootObservation)"
  - "novarocks-server/library/src/roles/worker/memory_pressure/pages.rs"
  - "tests/system-test-runner/src/scenarios/execution_failure/cluster_memory/probe/positions.rs"
---

## 问题

如何稳定重现查询池满时的排空和仲裁，又让分配器回收、Worker 保护和客户端结果保持可独立验证？

## 背景与执行事实

同一条 SQL 的读取、内存增长、FE 采样和远端确认分别由不同任务推进。固定延时无法证明取样时谁仍在等待。以历史峰值选择本次限额还会把调度、缓存状态和机器差异带入预期。即使池中已有两条查询等待，进程驻留量也可能没有达到 jemalloc 回收门槛。

## 考虑过的选项

1. 调整输入规模和等待时长。改动小，但并发变化后可能再次错过目标区间。
2. 向仲裁器直接提交构造的快照。适合策略测试，无法证明真实报告、原请求的取消和实际退出。
3. 在开发构建中控制原工作何时继续，分别核对原始事实与物理联合条件。采用此方案。

## 裁决

开发会话在启动前声明原语句、Worker、动作位置及允许的增长量。Task 在已经接收输入等可恢复位置交出进展，等待依赖唤醒。受控余额经原查询的 MemoryGrowth 登记。只接受真实池登记作为等待证明。Root 推进、Exchange 授信、消费和确认沿用原通道，不能以控制动作的完成代替这些事实。取消、停止和会话结束均须释放持有物。

FE 的 Manager 仍拥有时钟、在途读、发布与裁决。会话可以请求排清、准备一轮、触发一轮和恢复。Manager 在原循环确认阶段，控制端不能写入报告、指定胜者或倒拨时钟。按同一版本的实际 Worker 报告独立复算并检查最终客户端结论。

预检列出已声明的输入。排空在接收端开窗时固定容量与竞争预算，选中原始队首时核对实际占用，授信提交与首次接管仍须各自成立。两份物理动作均到位后再检查合计的新增占用。请求的字节数、查询限额和一次可用量不能证明全机驻留上界。单次原始窗口与全调度的结论分开保存，专项另核尚缺的静态上界。

物理施压使用原 Worker 分配器的存活块，观察真实采样、回收及实际提交。专项分别检验双等待期间的回收和第二次选择取样前的新增实占。只有证据完整且单独缺少物理联合条件才记未覆盖。执行失败、证据缺失和未运行分别保留。日常测试不提供联合命中的结论。

## 代价与边界

开发态增加 Task 和 FE 控制接线、唤醒、动作文件与观察事件。受控等待会改变调度，受控余额不代表物理页，保留 Root 引用会延长原存储的寿命。自然竞争和真实回收须独立观察。双集群运行占用两份角色和夹具资源，内存预检只约束声明的输入，不保证运行途中有足够资源。实现不增加面向用户的 SQL、配置或 RPC。新增位置需同步核对生产推进点、取消路径和独立判据。
