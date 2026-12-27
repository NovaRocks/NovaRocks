---
id: ADR-0282
title: "BE query memory is decided by the original Work"
domain: [memory-governance]
status: active
supersedes: []
partially-supersedes: [ADR-0167, ADR-0197]
superseded-by: null
partially-superseded-by: [ADR-0298, ADR-0318]
date: 2026-11-28
provenance:
  - "discussion: 2026-11-27, unified BE query memory admission at original publication boundaries"
  - "discussion: 2026-11-30, stable Work attribution and bounded ordinary reservations"
code-anchors:
  - "novarocks/memory/src/account/work.rs (WorkBudget, WorkBackingCredit)"
  - "novarocks/memory/src/lane/work.rs (WorkCommitment, WorkStock)"
  - "novarocks/execution/worker/src/worker_task_execution/execution_host.rs (WorkerTaskExecutionHost::prepare_and_install)"
  - "novarocks/worker/src/host.rs (TaskScanSourceIssuer::with_task_memory, TaskScanSourceIssuer::issue)"
  - "novarocks/execution/src/exec/pipeline/driver_step.rs"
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
| 普通数据交付 | 原算子、队列或独立工作在既有发布点核对整个 Work |
| 停止和真实末次释放 | 原 Work 保留首因。Allocator 使用分配来源结清仍有引用的 backing |

[ADR-0167](ADR-0167-size-banded-allocation-attribution.md) 的带标记分配使用稳定来源。[ADR-0197](ADR-0197-observation-owner-shards-and-coverage-shadow.md) 的观察分片保留带符号的净消费。M03b 的第一版为每次普通交付签发记录。出现长寿命的接收 body 后，同一个 Work 的独立历史发布占用了大量进程槽位。M03b-1 在开户时取得一个带代次的普通来源，实际 backing、独立预付凭据与有待发布的槽事实保护其寿命。

## 考虑过的选项

- **用诊断快照裁决（设计否决）。** 采样允许并行变化，不能提供发布前的准确承诺。
- **逐次写共享计数（保留作直记路径）。** 可准确计入全部普通量。小额并发分配会集中写同一个 Work 计数。
- **保留原发布点，按 Work 采用有界预留（采用）。** 已入账的普通临时量与已发布结果共同占用 Work。小额分配可消费线程局部预留，持额名额和批量共同限定提前拒绝的幅度。

## 裁决

1. 原 Participation 为本 BE 的本次查询尝试开户。生效限额取节点上限与有效会话限额中的较小者。节点缺省取已配置治理容量的四分之一，向下取整。BE 日志记录节点值、配置治理容量和上限来源。原 Task 和独立的 Participation 工作从同一个 Work 取得裁决能力。
2. 查询限额比较值为 `C_limit = C_funded + L_ordinary + R_unused`。分配钩子在物理操作成功后计入真实布局的净增减。同一 Work 的普通带标记 backing 使用同一个来源，显式出资与服务来源继续保留真实身份。跨 Work 实际增长仍退回原 backing 的账，缺少增长资格由发起者在原安全点报告。
3. Work 裁决是锁序的叶子。各作者先完成原队列、关闭、重放与存储资格准备，再于首次可见前读取比较值。等于上限可通过。兄弟步骤的在途普通量参与比较。已有 94 MiB，两个步骤各持 6 MiB 时，首次检查冻结 106/100，两次均拒绝。一个步骤先完成退款时，100/100 可以通过。远端已记录的 End 单独保留，接收端第一次成功返回本地 EOF 前同样检查 Work。
4. Root 构建、segment 和发送别名沿原结果 backing 信用延续。原 per-Root 与进程窗口保留真实背压。Native Exchange 维持完整单元、首次解码和重放语义。传输服务自己创建的编码缓冲沿 [ADR-0277](ADR-0277-third-party-encoding-buffers-use-transport-headroom.md) 记账。
5. 清理继续由 [ADR-0278](ADR-0278-query-memory-follows-original-execution-ownership.md) 的原执行宿主推进。关闭阻止新的普通生产、名额和补额。必须继续轮询至实际退出的调用使用原 Work 的归属绑定直接记录增长与退款。作用域退出时，发布净消费、退回余额与名额。退休时仍活的 backing 归为残留，最后实际释放找到原来源。
6. 事前净申请 `Δ > 0` 比较 `C_limit + Δ`。拒绝保留拟比较金额、原请求和净增长，原额度、峰值和生产资格保持。已付额度内兑现仍受生产资格保护。事后结清先记录真实增长，再判断已入账比较值是否越界。已有首因保持。
7. 预留只用于 Work 限额。设 `H` 为有效上限，`N` 为 BE 实际执行线程数对应的持额名额，`Q` 为批量上限，`k` 为回吐倍数，`ρ ≤ 1/16`。每 Work 的批量为 `min(Q, floor(ρH/(kN)))`。当前实现起始参数为 `Q=1 MiB`、`k=2`、最小批量 4 KiB。小于最小批量或无名额时直接计入。整批补额与关闭使用同一个原子顺序，补额后仍须在上限内。可撤销的事前拒绝以 `C_limit + Δ − Δ` 还原基数，后置拒绝取已入账值。当刻承诺落在基数减 `floor(ρH)` 与基数之间，最低为零。
8. 对象存储的 HTTP 客户端和连接池由 BE 进程长期持有。请求和响应流的第三方传输步骤在该服务的归属内执行。范围读取将收到的字节写入原 Work 预先分配且结算的结果 backing。

## 接受的妥协（诚实记录）

普通构造可以先产生临时分配，钩子只记账，原安全点才裁决。其他线程的闲置预留可以在规定比例内提前触发拒绝。小分配、共享服务及 allocator 保留页沿原进程观测口径解释。

为一次同步操作预授的资金域从登记起保留已批准的工作集，直到原调用方首次进入作用域或放弃。维护仍可回收其他未占用资金。放弃和退休沿原资金域退回闲置额度，作用域开始后依实际退出结清。

节点结清把共享资金树、树外独立 backing 凭据和可覆盖的普通存活量各计一次。未覆盖的正负消费样本只用于诊断。监控中 `novarocks_backend_memory_work_records` 展示活动、残留和覆盖缺口，`novarocks_backend_memory_work_bytes` 展示限额比较值、各 Work 峰值的和、普通消费样本、独立凭据和结清承诺。观测版本由 `novarocks_backend_memory_work_observation_revision` 提供。实际 backing 的物理观察继续沿 allocator 与 lane 指标。逐交付记录、专属分段与启动预留已退出。

这一阶段使用已有共享资金边界，随后可在同一 Work 上接入相邻任务的等待准入和真实工作集估计。

## 何时重新评估

独立工作如果改变发布作者，先确认实际归属、原关闭锁序、失败出口和末次释放。调整节点缺省值时，按代表性负载重新校准并运行原生 `1FE+3BE` 验证。
