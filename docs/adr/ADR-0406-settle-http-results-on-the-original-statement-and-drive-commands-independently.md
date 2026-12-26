---
id: ADR-0406
title: "Settle HTTP results on the original statement and drive commands independently"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0370
    scope: "Only the synchronous construction work in rule 1 moves to the dispatch executor. Keep activation custody, online installation and writer supervision."
    link: "ADR-0370-run-each-logical-execution-with-one-writer.md"
related:
  - "ADR-0335-admit-statements-once-and-release-on-consumption.md"
  - "ADR-0340-query-failure-isolation-and-bounded-waits.md"
  - "ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md"
  - "ADR-0396-retry-root-reads-and-succeed-after-delivering-end.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 statement settlement, execution supervision and independent cleanup"
code-anchors:
  - "novarocks/query/statements/src/protocol_delivery.rs (StreamSettlement)"
  - "novarocks/query/trino-http/src/registry.rs (TrinoQueryRegistry::get, reconcile)"
  - "novarocks/query/trino-http/src/registry/observer.rs (observe)"
  - "novarocks/server/coordinator/src/query/command_task.rs (supervise_command)"
  - "novarocks/query/statements/src/session_control/statement_action/detached.rs (detach_residual)"
  - "novarocks/server/coordinator/src/query_execution/backend_execution_adapter/activation_cpu.rs (ActivationWork::dispatch)"
  - "novarocks/server/coordinator/src/query_execution/dml/planning_cpu.rs (WritePlanningCpu)"
---

## 问题

客户端暂停取页或放弃命令结果后，谁决定原语句的结果，谁继续执行、收取退出并保管尚未处置的材料？

## 背景与执行事实

一条语句可以包含多段执行。写者交出流的 End 或内部结果后，该段的承诺已经生效。此时客户端可能还没取走末行，语句也可能尚未封定成功。写入还可能有一份已经提交、仍需清理的清单。四种事实各有负责者。

| 事实 | 负责者 | 不能据此推断的事 |
|---|---|---|
| 原语句首因、外部效果与封定 | 同一代次的 StatementDecision | 通知先到就能改写原因 |
| 一页已经发布 | QueryEntry 的请求状态和生产状态 | 响应已写出、引用已释放 |
| 命令已返回 | 原任务的 CommandReturn，角色另收取一次 Join | 接收端仍在、关联 CPU 工作已退出 |
| 清理已结束调度 | 原来源交回退出结论或交出清单和责任 | Connector 已处置清单、Root 已释放 |

## 考虑过的选项

- **读者结束时带回整份结果，设计否决。** 由一个对象负责析构很直接。读者可以等待读取或背压，期间执行失败已可见。推迟交给原决定会让后到的取消抢先结算。
- **命令和普通读共用逐项扫描，设计否决。** 只需一个唤醒入口，但正在执行的一轮会挡住无关命令。若只靠原驱动检查截止，被借出的一轮还会阻止接管。
- **统一把保管当作仍在清理，设计否决。** 可以少一种退场结果，却无法给已终局的清单指定下一次真实唤醒。反复提交或把普通清理拒绝记成健康故障都会改变原业务含义。
- **按来源推进并由角色监督，采用。** 保留原运行时、执行器和回收器。只有同步计算交给 CPU 作业，在线调用和清理仍由原持有人执行。

## 裁决

1. **先记首因，再发通知。** 普通读的 Consumer 在发布流失败前向原决定报告。交付方在释放出错的交付对象前报告具体错误。管理取消只有在原授权胜出时才留下回执。读者拿走流，协议保留 StreamSettlement。读者的退出由独立观察者收取，条目过期也要接续等待。
2. **取行与发布在同一轮。** 等待数据时让出请求锁，醒来重查 token 和重放页。从取走行到安装不可变页持续持有请求锁和生产锁。沿用 ADR-0335 的许可归还时点和 ADR-0396 的 End 承诺。写者失效仍由 ADR-0370 的外层监督报告，语句成功封定后不再翻案。
3. **一次命令，一个推进者。** 角色从启动起持有原任务和结果发送端。放弃接收只请求停止。命令直接借出已绑定的 Action，交付后按来源启动残余任务。共享扫描继续处理普通读等原有入口。排空先订阅，再查全部登记。关闭入口和最后一次移除都在锁外通知。
4. **接管先核对原件。** 沿用 ADR-0340 的截止与代次。持登记锁重读命令绑定，真正返回先赢时仍等待原 Join。切断先赢时只交出一次等待权，待原轮归还后才推进。成功残余只在交付、结算且仍有本地清理时计时。观察者取得来源锁后按当前起点重算，转到远端等待或进入新阶段都可能使旧通知失效。
5. **退场区分退出和保管。** 已处置才释放原件。无后续工作但仍有责任时，将清单、凭据、诊断和原工作交给 QueryReaper 保管，交接后移除登记。保管本身不报告健康失败。真实 panic 或退出无法确认仍走异常路径，已接管的工作只向原回收任务交回未决原件。
6. **计算与安装分开。** 保留 ADR-0392 的 Worker 等待、受理和放置。部分替代 ADR-0370 裁决 1 中激活计算所在的位置。DispatchExecutor 负责写规划、编码、激活材料和逐 Task 计长。原作业持有访问权与在线反馈，复核停止后才安装。描述符在获准发送时物化。

## 接受的妥协（诚实记录）

每个活跃命令多一次结果交接，残余推进与截止观察各有调度成本。长轮询可以让出锁，已经取行的请求仍要串行完成页构造。取消不能抢占正在执行的同步计算。未能处置的原件可以持续占用资源至进程退出。客户端看到失败也不能据此安全地重试一次结果未知的提交。

## 何时重新评估

若测量表明页构造显著拖慢取消，重新核对页发布的原子范围和重放保证。若大量空闲任务或 CPU 排队成为主要成本，再比较能维持逐来源唤醒和独立截止的调度方式。若 Connector 能提供可恢复的清单接收凭据，再决定如何在确认移交后释放进程内原件。
