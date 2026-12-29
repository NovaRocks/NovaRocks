---
id: ADR-0439
title: "Apply current Worker memory at statement admission"
domain: [distributed-query-lifecycle, memory-governance, configuration]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0422
    scope: "Enable group memory limits and per-group exports. Retain selection, policy and grant lifetime."
    link: "ADR-0422-admit-statements-through-hierarchical-resource-groups.md"
related:
  - "ADR-0341-arbitrate-cluster-memory-on-the-original-query.md"
  - "ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29, Trino-compatible resource group memory admission and observation"
  - "reference: Trino 484 InternalResourceGroup and AbstractResourceConfigurationManager"
symptoms:
  - "还有并发名额，为什么新查询一直排队？"
  - "resourceGroupBlocked"
code-anchors:
  - "novarocks/server/coordinator/src/application/quota_refresh/memory.rs (MemoryInput::take)"
  - "novarocks/query/admission/src/admission/refresh.rs (QuotaRefresh::complete)"
  - "novarocks/query/admission/src/admission/tree.rs (Queue::release)"
  - "novarocks/query/admission/src/admission/tree/statistics.rs (Queue::grant_path)"
---

## 问题

多个语句在不同 Worker 上同时增长或释放内存时，如何决定层级资源组能否再启动一条语句，并解释谁解除了哪一层限制？

## 背景与执行事实

一条原语句在叶组只申请一次。它可能先后或同时安装多个分布式执行。同一执行跨多个 Worker，一个进程上也可能有多个 Task。CPU 和扫描是递增计量，查询内存可以下降，归还名额后不再占组用量。Trino 484 的组内存软线约束启动资格，允许已经运行的查询继续增长。

| 事实 | 依据 | 有效期 |
|---|---|---|
| 集群容量 | 当前连续成员各自最后一次成功的池容量 | 排空期间保留，失去成员身份立即失效 |
| 原语句余额 | 在每个成员的完整报告中，对已安装的不同执行键分别取正值，再相加 | 执行退出可取消集合不清账，整份新报告可清零，退位扣除余额 |
| 路径与限额 | 首次成功配置的实际组和各级祖先 | 同一 FE 进程复用，比例随容量通知重新换算 |
| 运行数和累计启动数 | 原申请获准 | 运行数到实际归还，累计数跨归还保留至进程退出 |

## 考虑过的选项

- **设计否决**。按峰值或累计正增量治理。即使内存已经释放，等待者仍然无法启动。
- **设计否决**。把超时解释为用量归零，或用留存的高值发起新的低内存取消。前者会制造假名额，后者会使用已经失去仲裁资格的报告。
- **成本否决**。每次分配向 FE 申请许可。它会把热路径变为跨进程同步，也超出 Trino 组软线的语义。采用已有报告和串行刷新。

## 裁决

1. **按连续身份替换报告**。一次成功覆盖该成员整份旧值。尚无报告者不贡献容量和用量。报告失败保留最近成功值及时间，仲裁仍依自己的新鲜度规则。成员变化可提前唤醒，文件模式须在就绪前接通并应用首份视图，默认模式不订阅组内存。
2. **按原申请整轮提交**。锁外查同一份视图，回锁只更新仍在运行的原申请。即使合计未变，也须替换分项。统一更新容量、所有受影响路径及候选后再授予。成员唤醒不补扣 CPU 或扫描，也不推迟常规轮。晚到的旧读数不能复活已归还者。
3. **逐级判断启动资格**。某级用量严格超过软线才触发内存阻塞。文件组省略软线等同 100%。比例初建截断，既有组收到新容量通知按最近整数换算。用组创建顺序区分通知前后的组。保留各层并发、配额及排序策略。
4. **区分解除和推进**。保存原阻塞、最后解除项及其更新序号，在每次占位前保存授予依据。消费名额的动作决定累计次数。授权查询可看路径，导出只用进程内不透明组号。标准排队到领取或首次失败为止，另记实际等待位的持有时间。

## 接受的妥协（诚实记录）

一轮之内可能连续授予多条语句，直到下次采样才看到新增用量。持续缺测可能让等待持续到期限，也可能低估用量。保留来源供诊断，查询硬限与低内存仲裁继续独立生效。动态组越多，显式开启导出的序列和抓取开销越大。进程重启后不能按旧编号续算。

## 何时重新评估

如果实际测量发现轮次间超调反复触发硬限，先分解报告和刷新延迟。若产品要求同步预留且跨节点授权成本有可接受的测量结果，再评估逐次申请。若长期缺测导致运行组持续无法恢复，先检查成员连续性与最后成功时间，再评估独立的过期策略。
