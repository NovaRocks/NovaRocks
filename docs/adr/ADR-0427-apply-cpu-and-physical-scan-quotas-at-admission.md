---
id: ADR-0427
title: "Apply CPU and physical scan quotas at admission"
domain: [distributed-query-lifecycle, configuration]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0422
    scope: "Enable CPU and physical scan quotas and qualify grants by effective capacity. Retain selection, queue policy and permit lifetime."
    link: "ADR-0422-admit-statements-through-hierarchical-resource-groups.md"
related: [ADR-0355, ADR-0395, ADR-0414, ADR-0416]
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27, quota recovery, subgroup eligibility and sampling at permit return"
  - "Trino 484: InternalResourceGroupManager and InternalResourceGroup at e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks-server/library/src/deployment_config/resource_groups.rs (prepare_file, SelectedFileGroup::configure)"
  - "novarocks/query/admission/src/quota.rs (GroupUsage::recover, GroupUsage::restrictions, Restrictions::can_run)"
  - "novarocks/query/admission/src/admission/tree.rs (Queue::grant, Queue::release, Queue::update_candidate)"
  - "novarocks/query/admission/src/admission/refresh.rs (QueryAdmission::begin_quota_refresh, QuotaRefresh::finish, Queue::apply)"
  - "novarocks/query/admission/src/admission.rs (StatementPlace::withdraw_failed, StatementPlace::settle, QueryAdmission::advance)"
  - "novarocks/server/coordinator/src/application/quota_refresh.rs (run)"
  - "novarocks/server/coordinator/src/application/workload_progress.rs (WorkloadJob::join)"
  - "novarocks/server/coordinator/src/application.rs (CoordinatorExecutionRuntimeOwner::drain_workload_until, CoordinatorApplicationHost::workload_progress_has_failed)"
---

## 问题

语句归还许可后，资源组怎样保留 CPU 和物理扫描消耗，又能在没有新请求时及时启动等待者？

## 背景与执行事实

并发名额随许可归还。一次扫描却可能用完整组的额度，甚至超额。下一条语句要同时等到名额空出和各级额度恢复。
同一份累计读数可能在运行中被多次读取，也可能在归还后继续增长。

| 状态 | 归属与寿命 |
|---|---|
| 原语句累计 | [ADR-0416](ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md) 的读端分别提供整句 CPU 毫秒和物理输入字节。两项各自单调，采样时刻可以不同 |
| 每次授予已计入的累计值 | `Queue::grant` 按 `RequestId` 登记原目标组、读端和两个初值为零的计数。归还时移除，子计算不重复登记 |
| 每级组已耗量 | 本组与后代的增量减去本级已恢复量。即使没有运行者也要继续恢复。各 coordinator 独立保管，重启清零 |
| 运行资格 | [ADR-0422](ADR-0422-admit-statements-through-hierarchical-resource-groups.md) 的准入树决定直入、等待与授予。每级独立判断，祖先约束所有后代 |

## 考虑过的选项

- **定时读取原语句，归还时只补本申请（采用）。** 沿用 Trino 484 按完整秒恢复、锁外读数的做法，FE 只读已有累计。长查询仍持有许可时就能影响后续授予。
- **仅在归还时计入（设计否决）。** 无须定时读取，但长查询已经用尽额度时仍会放行新申请。只靠提交或归还触发调度也会让空组中的等待者错过恢复。
- **每次 Task 报告都推给准入器（成本否决）。** 用量可更快生效，代价是调度锁竞争随 Task 报告频率增长，还要在报告路径处理乱序与归还。
- **归还时重读同根其他语句（成本否决）。** Trino 484 的 `queryFinished` 会触发同根处理，取样无竞争时更新其他运行者，有竞争时可沿用旧值。重读能减少提前启动，但密集完成的短查询会反复扫描同一批运行者。
- **只在跨过软硬限时恢复子组候选（设计否决）。** 这能减少资格更新，但软区间内也会恢复并发。没有其他用量变化时，父组可能一直找不到已经有空位的子组。
- **把恢复与补差合成一次更新（设计否决）。** 可以隐藏中间的空位，却会让读取期间的提交仍面对旧已耗量，期间归还的新用量也可能被本轮扣减。保留 484 先恢复再读取的可见顺序。

## 裁决

### 取首次成功配置，按级判断

沿用 [ADR-0395](ADR-0395-interpret-resource-group-files-as-trino-does.md) 的文件解释。预览与启动检查全部模板的周期依赖与未舍入的软硬限关系。
首次配置实际路径时只换算已启用的维度。时长四舍五入到毫秒，扫描量用字节。换算越界时该级配置失败，按内部来源定位模板字段或顶层周期，
客户端只收到配置错误原因。相同分段再次命中另一模板时，复用首次成功的设置和已耗量。

直入和候选共用 `Group::has_capacity`。CPU 或扫描已耗达到各自硬限就阻止新增，保留全部命中原因。
否则本级运行数须低于有效并发。只配 CPU 硬限时，软限取硬限。无 CPU 限额或已耗低于软限时，有效并发等于配置硬并发 H。
在 CPU 软限 S 到硬限 C 之间，按 Trino 484 的 `canRunMore` 从 H 和 CPU 已耗 U 重新计算。

```text
S <= U < C
penalty = (U - S) / double(C - S)
effective = max(1, min(H - 1, floor(H * (1 - penalty))))
```

`H - 1` 用有符号运算。即使 H 为零，软区间仍有一个名额。例如软限 `0.4ms` 舍入到零，硬限为正时空组就在该区间。
两限相等时没有软区间。折减不改变等待上限、调度权重或已经授予的许可。

### 按原申请逐维补差

锁外读取，回锁后按原申请查找当前已应用值。运行项已移除就跳过整份读数。仍在运行时，CPU 和扫描各自只计超过已应用值的部分，
先按 `u64` 求差，再沿授予时的目标组向根逐级饱和加到 `i64` 已耗量。后来挂接子组不会改变原目标。组恢复不降低申请已应用值。

例如已计入 `(4 ms, 10 MiB)`，归还方先读到 CPU 5 ms。刷新方抢先提交 `(6 ms, 12 MiB)`，归还方再读完扫描量并提交 `(5 ms, 14 MiB)`。
第二份只补 2 MiB。整对相减会退回 1 ms，整对丢弃会漏掉 2 MiB。这里容许的是两个读者交错，原 Task 的累计仍须单调。

### 每轮公开两次更新

1. **先恢复并更新候选。** 所有根共用单调秒边界，只前进完整秒并保留余数。只遍历非零已耗组。
   每级每维按自己的硬限 L 和该维全文件周期 P（毫秒）求每秒恢复量，沿用 484 的 `max(1, java_long(1000.0 * L / P))`。
   正限额除以零时速率饱和，零除以零转整数后取下限 1。按完整秒数饱和乘减，已耗最低为零，超额照留。
   未设硬限的维度仍向上传递完整增量，本级逢整秒清零，永不阻塞。更新候选后取出运行项身份和读端。
2. **锁外读取，再补差并调度。** 两次持锁之间，提交可按已恢复的名额直入，归还与撤回可推动等待者。
   第二次持锁在当时的树上补差并更新候选。即使读端为空或没有增量，仍从当前有等待者的根推进，逐条复核关闭、期限与取消。授予在锁内生效，通知在锁外交付。

两次更新各自从子到父重算受影响路径。父组受限时保留合格子组。分支持续合格就保留原顺位，即使提供候选的子组发生变化。
曾失格的分支按原策略重新加入，已被选中的照常轮转。

例如 H 为 4，CPU 软硬限为 2 s 和 4 s，周期为 8 s。已有一条运行，已耗 3,500 ms 时有效并发为 1。
恢复一秒后已耗 3,000 ms，有效并发为 2。若累计没有增量，Trino 484 直接检查根，却可能要等子组第 4 秒降到软限以下才把它重新列为候选。
这里根与子组都在第 1 秒更新资格。代价是软区间内也要维护父级候选，收益是无需等待另一次无关的用量变化。

### 归还补一次，退出分开收取

未授予的申请只退出等待队列。已授未领取的撤回和领取后的结算都只读取本申请，回锁复核身份与阶段。
同一次更新补差、移除运行项、归还名额并从原根调度。迟到的 Task 用量不再计入组。
保留 [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 的许可、交付与实际退出边界。

沿用 [ADR-0355](ADR-0355-supervise-role-coordination-separately-from-query-execution.md) 的协调运行时。
默认组和文件组都由每个 FE 的一个刷新作业串行推进，首轮直接运行，每轮结束后固定等待 100 ms。期限作业独立运行。
准入开放前确认作业存活，运行中提前退出由角色健康检查报告。排空先关准入并移除等待者，取数中的一轮也不得重新授予。
最终清理在角色剩余期限内先收取刷新和逻辑执行监督，再停通知接收方。已收取的作业即使失败也移出待收集合，
保留原始原因并继续清理其他作业。超时只保留未收取的原作业供重入，最终放弃沿进程停止路径处理。

## 接受的妥协（诚实记录）

采样、传输和刷新都有延迟。恢复后补差前，新申请可能早于等待者取得许可。即使没有正在进行的刷新，
归还也可能让后继提前启动。例如硬并发 2，硬 CPU 4 s，Q1 实际累计已到 4,000 ms，准入只计了 3,500 ms。
Q2 零增量归还时，Q3 可以启动。补入 Q1 的 500 ms 后只阻止新增。归还后的尾部用量也可能少计。

各根仍共用队列锁。非零组与等待根索引避免逐轮遍历历史空组，批量恢复时 `weighted_fair` 仍可能为 N 次授予访问 O(N²) 个候选，其他根也会等待。

## 何时重新评估

- 若实际负载中提前授予频繁造成资源争用，分别测量 Task 报告、定时刷新与归还之间的延迟，比较推送增量或归还重读同根的收益与锁竞争。
- 若同秒恢复大量兄弟组拖慢其他根，按候选访问次数与锁等待复核分根调度和策略索引。
- 接入组内存和统计时复用 `Restrictions`、候选更新与作业健康检查。内存按当前占用变化和退位释放，单独处理其下降，不能套用累计补差或整秒恢复。
