---
id: ADR-0315
title: "Resume task observation by source revision and derive fences from ordered facts"
domain: [distributed-query-lifecycle, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0347
    scope: "Include per-node split progress at installation and thereafter. Preserve immutable revisions, resumption and reply capacity checks."
    link: "ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md"
  - id: ADR-0350
    scope: "Rules 3 and 4 on ordered Quiesce and membership inference. Keep the applied prefix, generation, source revision and response capacity checks."
    link: "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
  - id: ADR-0373
    scope: "Only query memory attribution of the observation index and retained control state. Preserve revision tracking, resumption, retention and reply capacity checks."
    link: "ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md"
partially-supersedes:
  - id: ADR-0161
    scope: "Rule 8 on covered observation and the cumulative membership-list representation in rule 10"
    link: "ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md"
date: 2026-12-10
provenance:
  - "discussion: 2026-12-09 source revision resume, ordered Quiesce facts and declared Apply reply capacity"
code-anchors:
  - "idl/novarocks/service.proto (SubscribeTaskStatus, ObservationBookmark, ApplyTaskOperationsRequest, ApplyTaskControlOperationsRequest)"
  - "novarocks/coordination/worker-decisions/src/observation.rs (ObservationSource)"
  - "novarocks/worker/src/control_runtime/node_execution_host/observation.rs (NodeExecutionObservation::publish)"
  - "novarocks/coordination/attempt/src/core/observations.rs (Core::drive_observation)"
---

## 问题

Task 数增长时，协调者怎样从断开的状态流续接，并确定正常关闭时哪些 Task 已被 Worker 接管？

## 背景与执行事实

| 事实 | 作者与用途 |
|---|---|
| 源修订号 | Worker 为准确 Participation 的观察事实分配单调递增的位置。同一事实键存最新值及其修订号，有序索引按修订号查找待补发的键。 |
| 续接位置 R | 协调者保存已应用覆盖前缀。该位置跨同一源的订阅代际单调保留。 |
| 围栏修订号 F 与人数 N | Worker 在 Quiesce 关闭新建时冻结已接管的累计人数 N，在同一个观察源提交围栏事实时确定 F。 |
| 实际停止 | Task 的原执行所有者提供实际退出事实。接管、安装、终态和退出分别沿各自边界观察。 |

## 考虑过的选项

- **单一源修订号与有序围栏。** 采用。同一 Participation 的事实共享源顺序，使每代请求和围栏可以使用定长字段。
- **逐 Task 游标与分段围栏成员。** 成本否决。逐键进度能表达没有共同全序的观察，但在同一源上，重连上传量和围栏成员传输量都会随 Task 数增长，还需要多帧的去重与中断恢复。
- **逐 Task 长轮询。** 成本否决。轮询能独立等待每个 Task。请求数和并发观察位置随 Task 数增长，Participation 级事实还需独立交付。
- **按身份创建取消墓碑。** 设计否决。墓碑寿命结束后再收到迟到 Create 会让已封闭的身份重新获得接管机会，与正常围栏关闭新建的保证冲突。
- **发送后按失败出处判断 Apply 是否已应用。** 成本否决。它可以提供诊断，但协调者仍需为超限回复单独分类和追踪应用结果。在执行前即可得到接收方上限和回执大小界限。

## 裁决

1. **一源一流。** 每个 Participation 使用一条服务端状态流。请求携带准确 Participation、非零 generation 与 R。首次 R 为 0。Worker 注册本代时原子地冻结源切点，拒绝超前于切点的 R。初始补发交付 `(R, 切点]` 内各事实键的最新值。切点之后才出现的键直接进入实时待交付集合。
2. **覆盖以实际交付为准。** 初始补发中再次变化的键保留切点内最早尚未覆盖的修订号，交付更新值即可结清该次变化。初始补发结束前前缀仍为 R。协调者只用当前代、已完整应用的 Bookmark 推进 R，代号、Bookmark 序号和初始完成状态按代重置。

   > 在以 R 开启的一代中，BE 发出 `covered_prefix = P` 时，对每个在 (R, P] 内任一修订号上发生过变化的键，本代都已交付一个不旧于该次变化的值。

3. **围栏与接管同序。** Quiesce 关闭新建。每个已接管 Task 的首版状态须先于围栏事实提交到同一源。Worker 从累计接管计数取得 N，先盖印并发布围栏事实，再回送相同的 F 与 N。同一围栏的重放沿用原 F 与 N。等待所需状态时，宿主继续推进可交付的事实。Participation 失败沿原失败路径结清等待。
4. **按覆盖前缀判定成员。** 回执与观察事实的 F 或 N 冲突属于契约违反。协调者应用到 F 后，在冻结 Task 图中把有任一版状态事实的 Task 判为已接管，并核对总数等于 N。没有状态也从未被证实接管的 Task 判为 FencedOut。已证实接管却缺状态，或 FencedOut 后又收到接管证据，属于契约违反。正常 Release 仍等待准确的实际停止及原冻结依赖。Absent Task 保持无取消墓碑。
5. **回执容量在应用前核对。** 两个 Apply 方法都携带协调者本机该方法的有效响应接收上限。Worker 取它与自身发送上限的较小值，先保证整批最小拒绝回执可编码，再按序以准确回执长度或可证明的编码上界核对每项。超限的项返回有界的容量拒绝，操作保持未应用，后续项继续处理。协调者收到超出已声明上限的帧时按契约违反处理。
6. **事实留存与升级。** Participation 存续期间保留事实，合法的 R 始终可续接。静态计划包和持久格式沿各自契约。RPC 线路随 [ADR-0295](ADR-0295-admit-native-backends-by-release-version.md) 按发布版本整组切换。

本条部分替代 [ADR-0161](ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md) 第 8 条和第 10 条中的累计成员列表表达。第 10 条的接管与 Quiesce 同序、Absent Task 无取消墓碑以及等待实际停止的规则继续有效。

## 接受的妥协（诚实记录）

- Worker 为每个事实维护修订号和索引，为每代保留尚未覆盖的位置。索引和保留状态占用内存，随所属 Participation 的查询归属管理。这换取了与 Task 数无关的重连请求，以及只补发变化过的键。
- 围栏回执独立证明关闭和人数。具体成员要等观察流应用到 F，流停顿时 Release 因此仍要等待。
- 无法提前得到回执准确长度时使用编码上界。保守上界可能拒绝最终值本可放入的操作，换取容量拒绝时明确的未应用保证。

## 何时重新评估

- 若需在 Participation 存续期间回收事实，先增加“R 早于最早保留修订号则重新全量”的分支，再启用回收。
- 若同一逻辑订阅需跨多个没有共同修订顺序的源续接，重新比较逐键游标。如果只少量需要独立查询的 Task 有独立时限，按实际规模重新评估逐 Task 轮询。
- 若测得保守回执上界频繁拒绝本可编码的操作，评估在同一 Worker 决定边界内取得更紧的上界或准确长度。评估须保留确定未应用的语义。
