---
id: ADR-0280
title: "BE query memory is decided by the original Work"
domain: [memory-governance]
status: active
supersedes: []
partially-supersedes: [ADR-0167, ADR-0197]
superseded-by: null
date: 2026-11-28
provenance:
  - "discussion: 2026-11-27, unified BE query memory admission at original publication boundaries"
code-anchors:
  - "novarocks/memory/src/account/work.rs (WorkBudget, PreparedPublication)"
  - "novarocks/worker/src/control_runtime/participation_host/work_issuer.rs (InstanceWorkIssuer)"
  - "novarocks/execution/src/exec/pipeline/driver_step.rs (StepDelivery)"
  - "novarocks/worker/src/root_result_channel.rs (RootResultChannel)"
  - "novarocks-server/library/src/app_config.rs (RuntimeMemoryConfig)"
---

## 问题

同一个 BE 上的一个查询尝试可以有多个 Task。Native Exchange、Connector、Runtime Filter 和 Root 在原 driver 停止推进后仍可能产生留存。单个算子或 Task 内的估算不足以裁决整个尝试的上限，也无法说明迟到释放应归还哪笔费用。

## 背景与执行事实

| 责任 | 原作者 |
|---|---|
| 封存单 BE 查询限额 | Worker 的原 Participation，键为其查询尝试和进程身份 |
| 事前授权 | 原共享资金路径先核对其约束，再提交本 Work 的净增量 |
| 普通数据交付 | 原算子、队列或独立工作在既有发布点提交已经准备好的 backing |
| 停止和真实末次释放 | 原 Work 保留首因。Allocator 使用分配来源结清仍有引用的 backing |

[ADR-0167](ADR-0167-size-banded-allocation-attribution.md) 的带标记分配继续使用稳定来源。普通发布增加独立的交付组，混合 resize 用扩展尾部同时保留原 backing 和新增长来源。[ADR-0197](ADR-0197-observation-owner-shards-and-coverage-shadow.md) 的观察分片和遮蔽继续服务普通观察。已治理 Work 的生产发布要求实际覆盖和交付记录，安装失败返回原 typed 拒绝。

## 考虑过的选项

- **用诊断快照裁决（设计否决）。** 采样允许并行变化，不能提供发布前的准确承诺。
- **同步累加每一次普通分配（设计否决）。** 一个工作会因同查询另一个工作尚未交付的临时 scratch 被拒绝，结果取决于并发步进时点。
- **使用原发布点与同一 Work 的裁决（采用）。** 各作者保留原关闭和实际退出规则，临时 scratch 留在当次工作内，真正依附结果的内存进入统一承诺。

## 裁决

1. 原 Participation 为本 BE 的本次查询尝试开户。生效限额取节点上限与有效会话限额中的较小者。节点缺省取已配置治理容量的四分之一，向下取整。BE 日志记录节点值、配置治理容量和上限来源。原 Task 和独立的 Participation 工作从同一个 Work 取得裁决能力。
2. 原资金路径先完成共享资金资格检查，再由 Work 检查净增长。真实 allocator 拒绝保留原请求与错误。普通 backing 在原交付点用实际留存结算。
3. Work 裁决是锁序的叶子。调用方在进入前完成 payload、布局和原队列资格准备。成功后才推进序号、交付或通知。普通交付越界封存第一原因，真实末次引用使用原来源退款。
4. Root 构建、segment 和发送别名沿原结果 backing 信用延续。原 per-Root 与进程窗口保留真实背压。Native Exchange 维持完整单元、首次解码和重放语义。传输服务自己创建的编码缓冲沿 [ADR-0277](ADR-0277-third-party-encoding-buffers-use-transport-headroom.md) 记账。
5. 清理继续由 [ADR-0278](ADR-0278-query-memory-follows-original-execution-ownership.md) 的原执行宿主推进。停止发布、原 Task 失败、所有工作已退出和最后分配已释放分别取证。跨线程最后释放能结清退休账户仍保管的费用。
6. 构造阶段保留结构、深度、取消和原资金检查。实际 backing 决定新账本的驻留。旧 BE tracker 不再参与字节准入。
7. BE 启动为普通交付记录池的静态索引和全部分段预留进程账本容量。Memory 按需发布稳定分段，实际分配字节与预留上界分别报告。交付记录与原显式资金记录各用独立的槽位。BE 在原监督循环内分批驱动 Memory 维护，已停止的资金记录可以在实际 backing 释放后归还，查询空闲时同样推进。
8. 对象存储的 HTTP 客户端和连接池由 BE 进程长期持有。请求和响应流的第三方传输步骤在该服务的归属内执行。范围读取将收到的字节写入原 Work 预先分配且结算的结果 backing。

## 接受的妥协（诚实记录）

普通构造可以先产生临时分配，交付前才知道最终 backing。超限结果保留准确的查询限额、裁决时承诺和第一原因。事前请求的字段随原作者提供。小分配、共享服务及 allocator 保留页继续沿原进程观测口径解释。

这一阶段使用已有共享资金边界，随后可在同一 Work 上接入相邻任务的等待准入和真实工作集估计。

## 何时重新评估

独立工作如果改变发布作者，先确认实际归属、原关闭锁序、失败出口和末次释放。调整节点缺省值时，按代表性负载重新校准并运行原生 `1FE+3BE` 验证。
