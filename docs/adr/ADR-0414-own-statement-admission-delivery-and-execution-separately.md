---
id: ADR-0414
title: "Own statement admission, delivery and execution separately"
domain: [pipeline-execution, distributed-query-lifecycle, crate-boundary]
status: active
supersedes: [ADR-0218]
superseded-by: null
partially-supersedes:
  - id: ADR-0216
    scope: "Replace general work credentials and tracking obligations. Retain Task, handle and checked obligation terminology."
    link: "ADR-0216-execution-vocabulary-participation-task-and-handles.md"
  - id: ADR-0335
    scope: "Separate admission, result accounting and management observations. Retain the single grant and settlement conditions."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
  - id: ADR-0121
    scope: "Drain original statements and pending delivery under one deadline. Keep one-way serving shutdown."
    link: "ADR-0121-frontend-serving-lifecycle-and-admission-drain.md"
  - id: ADR-0203
    scope: "Track pending terminal delivery in HTTP independently of admission. Keep page identity and replay."
    link: "ADR-0203-client-result-presentation-and-trino-paged-delivery.md"
  - id: ADR-0340
    scope: "Replace work credentials with concrete job supervision. Retain first cause, bounded waits and physical retirement."
    link: "ADR-0340-query-failure-isolation-and-bounded-waits.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 statement admission, result delivery, shutdown and supervised jobs"
code-anchors:
  - "novarocks/query/admission/src/admission.rs (StatementPlace::submit)"
  - "novarocks/query/results/src/result_window.rs (StatementResults)"
  - "novarocks/query/statements/src/cancellation/deadlines.rs (StatementService)"
  - "novarocks/server/coordinator/src/application/workload_progress.rs (run_original_progress)"
  - "novarocks/server/coordinator/src/server.rs (wait_for_delivery)"
  - "novarocks/server/coordinator/src/workload_lifecycle.rs (CoordinatorActiveWorkloads)"
---

# 语句准入、终页交付和实际作业分别收尾

## 问题

一条语句已经让出并发位置，客户端还在等待终页，远端清理也可能在继续。谁能决定下一条语句何时开始、什么时候可以关闭 HTTP、什么时候能够回收执行资源？

## 背景与执行事实

计数命令完成提交并发布计数行后，客户端还要沿原游标取统计终页。此时可让下一条语句运行。反过来，第一条语句还在解析时已经有人负责取消和停机，即使它还没有进入队列。把三者都记作一项工作会同时误判这两种状态。

| 事实 | 持有者 | 可据此作出的决定 |
| --- | --- | --- |
| 领取、期限、首因和结算 | Query Application 的原语句 | 还能否继续，何时释放一次许可 |
| 等待、授予和位置计数 | Query Admission | 哪一条语句可以开始 |
| 结果窗口、仍被引用的字节 | Query Results | 对应位置或保留量何时可归还 |
| 分页、重放和终页交付 | Trino HTTP | 还要为哪些原语句服务 |
| 执行、远端跟踪和本地清理 | 协调写者、Worker、各服务的作业监督者 | 哪个操作可以停止，哪些资源仍在使用 |

## 考虑过的选项

- **设计否决**。用一棵工作树的归零同时裁决准入、停机和资源回收。慢客户端会延长许可占用，提前释放许可又会让排空丢失终页。
- **成本否决**。在实际作业之外逐次签发工作凭证，再为每个异步回调维护一份退出记录。两套登记都要覆盖拒绝、取消和接管，仍不能代替远端关闭证据。
- **采纳**。沿用 Trino 将资源组排队和客户端取页分开处理的做法。NovaRocks 用同一语句决定连接准入与取消，角色直接监督本地作业。

## 裁决

1. Query Application 领取原请求后持有同一个语句上下文。解析和规划期限、管理取消、排队失败和成功封存竞争原决定。只在全局组按序排一次队。关闭新领取和授予时让等待者取得明确结果。已授予者仍按原业务条件结算。停止传播和唤醒在锁外进行，期限推进独立于查询的数据工作。
2. 准入库只决定队列与许可，结果库只保管窗口和引用计量。两者都不启动作业。准备期借用内部预算，不多占一个窗口。客户端、局部、内部与关闭窗口按实际占用归还。重放与响应可能共享载荷，各类读数不能直接相加当作物理内存。
3. FE 先关闭领取和授予，再等待已领取未结算语句及已结算待交付终页。先订阅变化，再依次读语句和 HTTP 的事实，交接期间不能漏掉二者。每条原语句只算一次，重放不延长等待。到期沿原决定取消并切断仍在取页的请求，保留已封存的业务结论。普通 HTTP 读取及其余服务共用原关闭期限。
4. 逻辑执行核心只发出开始跟踪、按证据结清或结束但远端未知的决定。协调写者及接管者沿同一份记录推进。未知不得计入已确认关闭。管理接口分别观察活动语句、授予、排队、执行、远端跟踪、待交付终页和结果保留，读数只供诊断。
5. FE 执行、Worker 订阅和扫描准备计时、目录物化等作业由实际运行它们的服务登记、停止并收取。等待者可以按期限移交原作业，物理回收仍看真实退出。一次通知阻塞或 panic 不得停住其他语句的期限推进。监督根异常沿原服务失败路径处理。
6. 共享代码通过受监督的作业或负责收尾的服务启动工作。裸启动禁令由 Clippy 检查，近端配置需保留适用的根禁令。私有提交点逐处注明谁收取退出或接手服务。第三方库内部启动由集成方核对生命周期，允许未解析路径的静态规则不能证明覆盖了第三方实现。

## 接受的妥协（诚实记录）

各来源按次读取，管理快照可能跨越一次状态变化。许可和执行读数同时为零时仍可能有待交付终页。即使终页已交付也无法证明客户端应用读过响应，失联的远端仍可能在运行。停机只在原预算内等待。

## 何时重新评估

引入多资源组调度时复核授予顺序和同一决定的接口。若允许跨 FE 续取结果或接管执行，需先定义可移交的页身份、业务结论和远端关闭证据，再修改排空条件。
