---
id: ADR-0335
title: "Admit each statement once and release its permit on result consumption"
domain: [distributed-query-lifecycle, memory-governance, runtime-role]
status: active
supersedes: [ADR-0230]
superseded-by: null
partially-superseded-by:
  - id: ADR-0421
    scope: "Limit the single global FIFO rule to default mode. Retain one grant and settlement per statement."
    link: "ADR-0421-admit-statements-through-hierarchical-resource-groups.md"
  - id: ADR-0414
    scope: "Separate admission, result accounting and management observations. Retain the single grant and settlement conditions."
    link: "ADR-0414-own-statement-admission-delivery-and-execution-separately.md"
  - id: ADR-0362
    scope: "Check EXECUTE before parsing on first receipt and KILL outside query locks. Preserve admission, original decisions and settlement."
    link: "ADR-0362-authorize-original-operations-with-role-local-policies.md"
  - id: ADR-0350
    scope: "Rule 5 on ordinary dispatch permits and queues. Retain real resource backpressure, permit settlement and separate cleanup."
    link: "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
partially-supersedes:
  - id: ADR-0147
    scope: "Replace the separate admission of query stages with one statement grant."
    link: "ADR-0147-process-local-work-governance-separates-responsibility-and-resources.md"
  - id: ADR-0161
    scope: "Retire peer geometry, preparation quotas and preparation busy. Preserve Task identity, installation, lifecycle and edge closure."
    link: "ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md"
  - id: ADR-0170
    scope: "Replace per-object FE prepayment for results and metadata. Keep public library configuration and real representation limits."
    link: "ADR-0170-third-party-crates-are-bounded-by-public-configuration-not-forked.md"
  - id: ADR-0198
    scope: "Retire result prepayment and additional grants for subordinate work. Preserve the logical owner and publication rules."
    link: "ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md"
  - id: ADR-0203
    scope: "Replace result budgets and settlement on terminal fetch. Keep original presentation and immutable page replay."
    link: "ADR-0203-client-result-presentation-and-trino-paged-delivery.md"
  - id: ADR-0217
    scope: "Settle after publishing the final complete row and obtaining the original business result. Preserve command counts and effects."
    link: "ADR-0217-sole-trino-entry-and-application-owned-completion.md"
  - id: ADR-0227
    scope: "Retire snapshot budgets and joint reply pricing. Preserve complete listing and true method limits."
    link: "ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md"
  - id: ADR-0237
    scope: "Retire workload ledger custody only. Preserve pure decisions and actual host ownership, including original control ports."
    link: "ADR-0237-pure-logical-execution-and-original-host-custody.md"
  - id: ADR-0308
    scope: "Retire per-window and aggregate replay prepayment. Preserve the original execution statistics and terminal projection."
    link: "ADR-0308-statement-execution-statistics-follow-original-task-work.md"
  - id: ADR-0310
    scope: "Cluster management schema 7 and same-version Root support. Preserve worker registration, identity and expiry."
    link: "ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md"
  - id: ADR-0312
    scope: "Retire the active result allowance. Preserve original query identity, history retention and eviction."
    link: "ADR-0312-observe-query-details-from-the-original-statement.md"
  - id: ADR-0328
    scope: "Remove ordinary joint prepayment and BE control slot gates. Preserve control progress and separate observation connections."
    link: "ADR-0328-isolate-frontend-control-sends-and-observation-connections.md"
date: 2026-12-16
provenance:
  - "discussion: 2026-12-15 statement admission, client delivery and control progress"
  - "reference: Trino 484 default resource group, e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/query/admission/src/admission.rs (StatementPlace::submit)"
  - "novarocks/query/statements/src/session_control.rs (queue_original_query)"
  - "novarocks/query/trino-http/src/registry.rs (reconcile)"
  - "novarocks/server/coordinator/src/rpc/apply_send_owner.rs (ApplySendPort::enter)"
  - "novarocks/rpc/transport-io/src/accept.rs (TcpAcceptor::accept)"
---

## 问题

一条 SQL 可能先读目录，再分多段计算、写入、发布和返回结果。哪一层决定它何时可以开始，哪一个事件归还并发名额，哪些资源在此后仍由原操作保管？

## 背景与执行事实

客户端看到同一个查询 ID。执行端看到的是不同寿命的对象。

| 事实 | 判断依据 | 后续仍可能发生的事 |
|---|---|---|
| 创建查询 | Trino POST 分配 ID 和初始游标 | 客户端可能永远没有领取 |
| 排队或授予 | 首次 GET 后用原语句根调用 `queue_original_query`，工作负载服务在同一锁内修改资源组 | 排队时可能撤销、失联、遇到原期限或关停 |
| Worker 接管 | 原 Task 创建操作的 Accepted 回执 | 准备线程稍后安装、失败或响应停止 |
| 业务完成 | 语句作者认定根数据完整，计算与必要发布均已给出结论 | 最后一批完整行可能仍在等待客户端推进 |
| 取尽并结算 | `registry::reconcile` 消费唯一的终态，同时没有未发布的结果行 | 同页重放、终页生成、响应写出、后台退出与远端清理各自继续 |
| 资源退出 | 原线程退出、实际调用完成、最后一个载荷引用释放，分别由原作者观察 | 远端状态可能仍未知，历史仍可查询 |

例如并发和排队各为一时，第一条语句的两页数据只发布了一页。第二条语句引用不存在的表，先等待。第三条合法语句在查表前收到 `QUERY_QUEUE_FULL`。第一条语句发布最后一页且满足成功条件，第二条才开始解析表名。此时第一条的终页甚至可以尚未生成。

## 考虑过的选项

- **每次发送或计算都预先申请联合额度，成本否决。** 可以在调度前统计完整的逻辑责任，但必须预测对象布局、并发扇出与别名寿命。控制通知也会等候释放它本应终止的工作。普通发送队列、实际工作线程和传输已有自己的等待条件。
- **等终页 GET 才允许下一条语句执行，设计否决。** 有利于将重放空间直接与在跑数量相乘，却让客户端在已经没有待发布行时继续占用并发。相反，只看计算结束会允许大量停读客户端继续积累未发布结果。
- **按原语句占用资源组，采用。** 对照 Trino 的默认全局组，允许有界排队并区分结果消费和 HTTP 写出。目录分析推迟到授予之后，放弃用等待期隐藏分析延迟。控制和观测使用独立进度路径。
- **文件选择器、分层调度和节点反馈驱动的软内存判断，待评估。** 需要独立定义配置兼容、组选择与反馈时序。当前只支持默认组，发现管理器文件时报错。

## 裁决

1. **同一句只排一次。** 首次领取时先解析、验证前置输入并确定原期限，耗时的目录访问、计划生成与执行在授予之后。读、会话命令、DDL、DML、统计、MV 和 SQL `kill_query` 同用 `global`。子计算和提交复用原根。排队和运行的缺省上限分别为 5000 和 1000，配置沿用 Trino 正整数范围。FIFO 先转移授权再唤醒，撤回和迟到唤醒核对原身份。真正队满返回 131074，期限耗尽返回 131075。
2. **管理操作找原查询。** 管理 PUT 和 DELETE 核对查询身份和调用者后申请同一取消决定，无需再执行一条 SQL。保留未领取、已排队、运行、已提交、已结束和已淘汰之间的差别。原先胜出的失败和外部效果不被改写。
3. **最后一行要发布，终页可稍后取。** 对成功读核对根结束和原执行结论，对命令还要核对发布、必要的最终处理及准确的完成形状。已计数和无计数保持区别。最后一个数据页发布后仍须向客户端提供终页，原数据重放与终页统计不得改变。失败和取消沿原结论结算一次。单纯收到 HEAD、重放、连接断开或写完响应都不能证明取尽。
4. **按消费推进。** 普通读和本地结果都保留完整行。达到分页目标即暂停，有更大的合法单行则单独发布。下一行不完整时先发已有前缀。保留真实格式上限、原数据流背压和取消检查。缓冲、快照、内部数据、重放和实际响应分别按引用观察，独立统计峰值。历史保留与清理无需再占语句名额。
5. **按物理资源等待。** FE 的普通发送继续消费真实分派许可和按目标及进程管理的发送队列。控制发送保持独立，纯关闭与混合更新按原语义分类。共享拨号核对身份、端点和代次，长订阅和短观察分开。等待 CPU、I/O、普通入口或发送队列期间沿原期限响应取消。保留真实调用、回执及析构的归属。传输回复不再向工作负载服务报价。
6. **接管与安装分别报告。** 原创建回执可重放，接管的准备输入按实际线程排队。停止能撤回未启动工作，已启动的保留到退出。纯协议核心判断原操作，宿主管理实际作业。控制接收、停止通知和 Exchange 需求推进不能排在慢数据作业或拒绝载荷的析构之后。正常关闭只影响准确目的地。
7. **同版角色按实际身份放置。** 版本、认证、存活进程和目录清单继续决定资格。Root 支持随同版程序提供，局部工作线程和存储设置不相互比较。对端数量和监听文件描述符不做静态乘积准入。运行期描述符用尽时监听器延迟重试，关停能打断等待。已建立的流及在途数据沿用实际所有者。
8. **观测和结论分开。** 集群响应版本为 7。排队数只统计真正等待授权的语句。保留实际参与、停止和结束跟踪时远端仍未知的区别。查询历史按同一 ID 保留组路径、等待、授予与归还事实。缺少授予时不得推测一段运行时间。

### 相关裁决的适用范围

- 取代 ADR-0230。纯决定、原操作代次和实际宿主仍按 ADR-0237、ADR-0329 运作。ADR-0147 的本机责任与资源区分、ADR-0198 的单一逻辑执行者和累计效果、ADR-0218 工作凭证版的阻塞入口与实际退出、ADR-0317 的执行器分工继续适用。
- ADR-0161 保留安装、可见性、边关闭和生命周期。ADR-0295 保留版本准入，ADR-0310 保留登记、拉取和进程替换。ADR-0328 的控制发送隔离及长短连接分离、ADR-0331 发送命名版的分派、发送和发布证据区分继续适用。
- ADR-0203 保留呈现格式和不可变重放，ADR-0217 保留应用层完成语义，ADR-0308 保留真实 Task 统计，ADR-0312 保留原语句详情、收缩和淘汰。与最终领取绑定的并发和按窗口预付的字节规则由本条替代。
- ADR-0170 保留第三方库的公开配置边界，ADR-0227 保留完整列举和方法真实尺寸，ADR-0277 保留第三方编码使用传输余量。不得恢复按每份快照、重放或回复预付的联合准入。

## 接受的妥协（诚实记录）

同样数量的语句可以有完全不同的扇出和内存峰值。停读的客户端仍能占用名额直到取消、失联、期限到达或继续取数。取尽之后的重放也会占用内存，多个分类的峰值未必同时出现。并发上限无法给出 RSS 上界。取消已确认也可能早于实际工作退出。描述符由部署者按真实负载配置，用尽时新连接仍会暂时失败。

## 何时重新评估

- 当实际压力可归因到缺少背压的某个生产者时，先核对持有者、停读和最后引用时间线，再评估该生产者的局部限制。只有真实测量证明局部治理不足，才重新比较联合预付的成本与收益。
- 需要迁移多租户规则或节点软内存反馈时，一起验证配置、选择、排队、取消与诊断。保留既有默认组的独立行为。
- 需要混合版本滚动升级时，重新定义 Root 能力协商及版本兼容。若运行期反复出现文件描述符耗尽，先区分连接泄漏、长期流与真实并发，再评估监听恢复策略。
