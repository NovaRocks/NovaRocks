---
id: ADR-0340
title: "Isolate query failures and bound waits without inventing physical exit"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0411, ADR-0387, ADR-0393]
partially-superseded-by-scope:
  ADR-0411: "Replace work credentials with concrete job supervision. Retain first cause, bounded waits and physical retirement."
  ADR-0387: "Unresolved exits of operator work. Root producer cleanup, query isolation and bounded statement waits remain."
  ADR-0393: "Rule 5, the Root producer row of rule 4 and the Root worker thread panic in rule 1. Root results are encoded on the driver."
partially-supersedes:
  - id: ADR-0237
    scope: "Allow the coordinator to transfer the original cleanup or unresolved custody before physical exit. Preserve pure decisions and original work credentials."
    link: "ADR-0237-pure-logical-execution-and-original-host-custody.md"
  - id: ADR-0198
    scope: "End failed or cancelled statement waits independently of detached work. Preserve readiness, publication, cumulative effects and actual convergence."
    link: "ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md"
  - id: ADR-0217
    scope: "Separate settlement and statement retirement from detached execution in rule 6. Preserve typed errors, completion authors and page replay."
    link: "ADR-0217-sole-trino-entry-and-application-owned-completion.md"
  - id: ADR-0218
    scope: "Rule 6 permits transfer of join responsibility and isolates lost exit evidence by query. Preserve work credentials and physical retirement."
    link: "ADR-0218-work-credentials-and-credentialed-entries.md"
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 query failure isolation, local termination limits and worker observation"
related:
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
code-anchors:
  - "novarocks/query/statements/src/cancellation/decision.rs (StatementDecision, PublicationOperation)"
  - "novarocks/query/statements/src/session_control/statement_action/detached.rs (cut_if_due, detach_residual)"
  - "novarocks/server/coordinator/src/query/command_task.rs (run_command)"
  - "novarocks/server/coordinator/src/query_reaper.rs (QueryReaper)"
  - "novarocks/server/coordinator/src/coordination/supervision.rs (recover, Guard)"
  - "novarocks/server/coordinator/src/coordination/supervision/takeover.rs (run)"
  - "novarocks/server/coordinator/src/task_execution/closing/record.rs (CloseRecord::settle)"
  - "novarocks/connector/iceberg/src/rest_protocol/http.rs (send_once)"
  - "novarocks/connector/iceberg/src/catalog_control/orphan_files.rs (delete_candidates)"
  - "novarocks/connector/iceberg/src/catalog/object_deletion.rs (ObjectDeletion::send)"
  - "novarocks/worker/src/local_activity.rs (WorkerLocalActivity)"
  - "novarocks/execution/kernel/src/runtime/termination.rs (Termination)"
  - "novarocks-server/library/src/supervisor/final_stop.rs (ProcessOwner)"
---

## 问题

一个查询的本地工作迟迟不返回或丢失退出证据时，谁可以停止等待，谁继续负责原工作，哪些故障必须停止整个进程？

## 背景与执行事实

语句的业务结果、外部操作的效果、客户端可见的终态和执行体的实际退出可以先后发生。写入已提交时，同一次调用仍可能在回收产物。取消已经生效时，已交给传输层的请求仍可能在对端提交。停止等待可以释放语句名额，无法恢复已经交出的删除权，也无法替阻塞线程销毁捕获对象。

| 决定 | 事实来源 | 决定的范围 |
| --- | --- | --- |
| 语句结算 | FE 原会话代次的 `StatementDecision`、原登记与已绑定的来源 | 首因、可见性、累计效果、会话占用与许可 |
| 外部变更 | 原业务操作持有的 `PublicationOperation` 和 Provider 的实际观察 | 这一步是否能交接，冻结前已知哪些效果 |
| 本地分离 | FE 回收器或 BE 原工作登记 | 停止等待，观察未停止的本地工作 |
| 物理退休 | 同一工作的执行者、退出回执和资源持有者 | 归还实际容量、移除 Scope、形成协议允许的回执 |
| 进程停止 | Server 对角色关闭窗口的监督，或不可恢复的共享故障 | 是否仍可继续服务、是否还有时间执行关闭步骤 |

## 考虑过的选项

- **所有工作都交回后才允许语句结束，丢失证据即停服。设计否决。** 单一完成条件容易核对，但一次局部阻塞就能长期扣住语句许可，一份丢失的回执就能阻止同进程的其他查询运行。证明不了某个执行体退出并不能证明共享调度器已损坏。
- **超时后直接生成 BE 退休回执。设计否决。** 这样能尽快释放协议记录，却会让同一条回执同时表达真实停止和停止等待。继续运行的工作仍可能访问原数据、内存和传输资源。
- **给每个 Action 和每层等待各设期限。成本否决。** 可以更早打断部分内部循环，但重复布置时钟和多套取消判断会增加维护负担，逐层重算预算还会拖长等待。采用原语句的一次决定和现有内部取消通知。
- **FE 限制外层等待，BE 在原位置观察。采纳。** Trino 484 的 `TaskManagerConfig` 定义 `task.termination-timeout` 默认一分钟、下限一毫秒，`HttpRemoteTask` 在协调端处理远端终止超时。Trino 取消时立即让查询进入终态。这里沿用它的配置，将期限用于 FE 本地等待和 BE 本地观察。FE 最多再等一个终止期限，让原操作交回已知效果或证明退出。BE 保留原协议的退出条件，避免改变已有回执的含义。

## 裁决

### 1. 按故障所属范围处理

能归属到原语句、逻辑执行、Task、参与或 Root 作业的错误、panic 和退出未决，只交给该项的原接收者。已定结论保持原样。单项失败不能关闭其他完成槽、改变角色的就绪条件或触发全局取消。真实的共享服务退出仍由角色监督者处理。

FE 共享语句监督根（区别于[单段执行的监督层](ADR-0370-run-each-logical-execution-with-one-writer.md)）自身的 poll、析构或 join 报告 panic，BE 控制任务 panic、共享队列损坏或 Root 工作线程在作业边界以外 panic，均由进程停止入口记录 `shared_corruption` 并终止进程。已确认的关闭取消单独处理。启动配置错误和分配器 OOM 沿各自原有路径处理。

共享线程上的一次 poll、turn、cancel、回调和析构必须及时交还线程。可能长期阻塞的步骤带着原工作义务交给已有独立执行资源。资源已满时沿真实队列等待或拒绝，不能靠补线程绕过容量。

### 2. FE 以原代次决定一次

- 原业务终局错误、期限、协议失败和取消竞争首因。记录首因及其单调时刻。成功可见性封口后拒绝晚取消，仍可报告真实编码或 EOF 错误。正常成功沿 [ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md) 的结果消费规则结算。
- 失败从首因起最多等本角色的 `task.termination-timeout`，已有更早的清理截止点或排空期限就取早。逻辑清理从首次故障切点覆盖整个执行体，包括循环之外的直接等待。远端回执按原接收时间判定。截止前未收到有效回执就结束跟踪，迟到的正回执不能改变此决定。
- 到点核对原会话代次、决定对象和已绑定的来源，切断原登记，冻结首因和效果。会话占用和许可只释放一次。语句结算与退休都不等已分离工作退出。旧执行体不能再变更会话、交付新行或授权新业务操作。已冻结的结果页按原结论重放。
- 命令从开始就由角色运行时启动一次。到点只移交等待原任务的责任。已经绑定 Action 时按原来源整体交接，正在执行的轮次回到原槽后再唤醒接收方。Coordinator 的回收器在执行运行时上继续推进原 future。无法推进的原件交给持有箱，保留到进程退出且不再析构。逻辑执行登记在交出未决原件后退休。
- 成功残余要求成功已结算、残余已移交且已进入本地清理，从最后一个条件满足时计时。正常结果背压、单纯等待远端事实不启动这个时钟。本地 GC 超期只分离清理工作，不推翻成功。成功终页在 Finishing 阶段等待远端收敛，沿原协议执行，此处的本地计时不限制这段等待。

### 3. 在最后本地准入后授权业务变更

每个业务作者在交给传输、原生变更或删除调用之前，同步核对原操作、期限与语句授权。授予本次调用与登记交接未决是同一个决定，锁内不执行 I/O、外部回调或析构。REST 先构造请求、完成可能失败的通知和最后一次 I/O 准入，再取得授权并立即执行请求。领取 journal、进入发布阶段或等待准入均不能证明已交接。认证、读取及写后取证不领取变更授权。

沿 [Iceberg 维护规则](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 核实候选路径后，批删按每次实际批调用授权，含尾批。逐文件删除时同一候选组内每个调用都要授权。交给文件系统之后仍可能等待网络准入与签名。这个批次可以继续完成，分离之后不能启动下一次业务调用。原操作已有的独立产物清理按原删除权继续。

按原操作分别保存已确认效果与在途步骤。未交接或已明确拒绝的提交可判 `KnownUncommitted`，交接后到冻结时仍无确定结果的步骤保留 `CommitUnknown`，已证实提交保留 `KnownCommitted`。同一删除操作可以同时存在已确认删除和下一批结果未知，只有已确认回执计入文件数和字节数。不同操作沿原累计规则合并。迟到结果用于收尾和诊断，不能改写已冻结的结论。未知提交或已提交都禁止盲目重试。

### 4. BE 在原位置观察，实际退出仍由原作者证明

| 工作 | 最早计时起点 |
| --- | --- |
| Task | 接受停止、中止、失败或正常进入清理 |
| 参与 | 接受 Release 进入 Releasing，或从任意状态进入 Aborting。仅在 Quiescing 等待 Release 时不计时 |
| Root producer | 接受停止或选出失败，或正常进入清理 |

期限到达只改变本地观察和排空等待集合。父项只等下层已分离工作时不重复计数，自身另有未停止工作时独立判断。若参与仅等待子项直到原期限过后，子项返回后才可运行的清理从恢复时单独观察。子项及时返回时仍沿用原期限。两种情况都不延长进程排空。等待方可以转交原 join 责任。移交、abort、超期、终态或丢弃观察句柄都不能证明实际退出。[ADR-0161](ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md) 的真实退休条件保留。不得据此提交 `ExecutionCustodyRetired` 或生成提前收敛回执。若 `HostReleased` 已经发生，保留原回执，迟归只推进尚未完成的步骤。

### 5. Root producer 每阶段只执行一次

1. 在原槽登记代次、清理阶段序号和待返回状态，再调用一次 `RootProducerJob::cleanup_step`。能当场完成的阶段可直接返回 `Exited`。异步阶段交出唯一一次工作的回传责任并返回 `Pending`。
2. 原完成方调用 `RootCleanupCompletion::complete`。在同一把锁下核对槽位、代次、清理状态、阶段序号及待返回状态。过期、重复或其他阶段的回执无法推进当前槽。
3. 完成先到时，原调用方返回后可见已保存的结果。完成后到时，由完成方将停放的槽重新排队并唤醒工作线程。等待中保留槽位，其他作业可以使用同一线程。唤醒、取消和超期均不得重调这一阶段。
4. 每个结果只消费一次。仅当退出证据已经丢失时使用 `Unresolved`，保留原件和仍占用的资源，只推进无依赖的后续步骤。单个阶段的 `Exited` 只证明本阶段退出。

### 6. 角色关闭沿用同一绝对截止点

FE 停止接单后排空，默认最多 300 秒。提前排空就从实际结束时起算，否则从排空截止点起算最终清理，默认 30 秒。并发取消、HTTP 监听、产品服务和 Host 各轮清理共用剩余时间。已在等待的 GET 可以立即写出取消结果，写入一旦需要继续等待就按原期限结束连接，不续开请求。BE 封闭新参与并中止未关闭参与，先等尚未分离的本地工作，最多等本角色的终止期限。随后监听关闭、确认入口关闭、回放清退、节点和扫描 I/O 等共用 30 秒。

Server 的监督线程独立于被等待的执行资源，按尚未完成角色中最早的截止点监督。运行时关闭也只消费余额。到点退出进程，不因一次 join 阻塞重开窗口。有分离工作时保留原进程运行时直到退出。测试用同进程部署沿用两个角色的原规则。

## 接受的妥协（诚实记录）

- 终态可以早于实际停止。未停止的工作会占用原槽、引用和内存，丢失证据的原件可能一直保留到进程结束。没有按分离数另设配额。持续积累会导致真实容量不足。
- 客户端收到失败时，已交接的外部变更仍可能生效，系统无法承诺跨进程接管或自动回滚。命令增加一次独立调度，以便原等待者离开后工作仍能返回。
- 期限只约束等待。共享线程上的同步阻塞、独立执行器耗尽或进程无法被调度时，其他查询仍可能受影响。进程按时退出也无法证明所有资源已经逐项回收。

## 何时重新评估

- 若共享查询作用域可以统一提供内部取消，或数据表明外层分离持续占用稀缺执行资源，重新评估内部等待点及回收器与控制运行时的分工。
- 若协议将远端终止与执行保管拆开，重新核对成功终页的远端预算、回执格式和真实退出条件，不能只改本地计时。
- 若分离量长期不回落，先按原种类定位未停止工作。若证实是某个共享回调长期阻塞，调整该调用的执行位置。若独立资源持续饱和，再评估容量或准入策略。
