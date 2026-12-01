---
id: ADR-0291
title: "Participation observations follow original close facts"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
date: 2026-12-01
provenance:
  - "discussion: 2026-11-27, local Participation lease expiry and Abort convergence"
code-anchors:
  - "novarocks/worker-protocol/src/participation.rs (ParticipationAbortOrigin)"
  - "novarocks/native-adapter/src/test_observation_controls/participation.rs (ParticipationObservationOutput)"
---

## 问题

开发观测如何证明一次 BE Participation 的本地租约到期、Abort 实际收敛和执行资源退出？

## 背景与执行事实

| 作者 | 事实与身份 |
|---|---|
| Worker Protocol Core | 单调时间检查决定租约是否赢得本地关闭，冻结 `ParticipationRef`、关闭代际及原因，同一代际的 `HostReleased` 进入原收敛回执。 |
| Worker 宿主 | 消费原效果和回执，保管实际 Task、Root 与宿主关闭。执行 Scope 的退休和查询重资源回落各有原作者。 |
| BE 开发角色会话 | 按实际语句和 BE 授权消费中立事实，拥有独立、有界输出与实际退出。角色授权遵循 [ADR-0175](ADR-0175-test-capabilities-and-finite-role-authorization.md)，编入条件遵循 [ADR-0181](ADR-0181-unified-development-capabilities-and-executable-provenance.md)。 |

## 考虑过的选项

- 以收到的 Abort 原因或 Task 终态推断本地到期及完成。设计否决。外来请求也可携带同名原因，Task 终态先于原宿主收敛，并且可以在随后保留期内继续可读。
- 沿原 Task 观测的 stdout、授权锁或生命周期线程池交付。设计否决。输出停滞会占用实际清理所需的执行位置或锁。
- 由 Core 签发类型化事实，再交给独立的开发角色会话输出。采用。诊断覆盖取决于实际授权、有限容量及写出结果。

## 裁决

- **来源随关闭冻结。** `PARTICIPATION_LEASE_EXPIRED` 只消费真正赢得关闭的本地时间裁决。`PARTICIPATION_TERMINATION_COMPLETED` 只消费原 `HostReleased` 后的 Abort 收敛，使用当轮冻结的原因。正常 Release 沿原正常路径。
- **推进不依赖交付。** Worker 投影准确 Participation 与关闭代际，非阻塞提交纯值。授权开发 BE 会话独立读取绑定、写入私有记录并收束输出。发行装配不创建该输出作业。
- **验收独立核对退出。** 以同一 BE、语句和关闭代际的记录证明顺序。以原资源快照和退出回执证明执行资源回落。重复、缺失或冲突的记录不能补成一次成功观测。

## 接受的妥协（诚实记录）

每个有限授权保留两个交付位置。容量耗尽、授权结束或写出失败会留下部分或缺失证据，原查询继续推进。场景必须同时读取观测和原资源快照，并承担缺证导致的验证失败。

## 何时重新评估

- 如果新增观测消费者需要每个授权消费多次关闭，先评估对应的代际授权和容量合同。
- 如果产品需要持久审计这类事实，重新评估证据归属、存储预算和失败语义，仍保持原 Core 裁决及资源退出的独立来源。
