# 架构决策记录（ADR）

本目录是 NovaRocks 的架构决策知识库：每条 ADR 固化一个**已裁决的设计问题**——背景、考虑过的选项、裁决、**接受的妥协**与**何时重新评估**。检索单位是「架构师会问的问题」，不是「当年做过的任务」。改动某子系统的架构级行为前，先在下方领域索引里找到它。

**范围检验（写之前先过这一关）**：ADR 记录的是**代码里长期成立的设计**，不是**某一次修复的裁决**。反事实检验——假设引发这次调查的那个故障从未发生，这条 ADR 还值得存在吗？值得则是 ADR；不值得，那就是一条案例（写进知识库的 `ops/cases/`），换类型。个案的原话、日志、定位路径、走过的弯路、那次修复选了哪个方案，全部归案例；ADR 正文**不叙述个案**，个案只以 `provenance` 的 PR / 讨论日期与 `related` 的案例链接出现。

**怎么写**：用 `workbench` plugin 的 `$ops-capture` skill（`.agents/skills/workbench/`，Codex 直接发现、Claude Code 经 `.claude/skills` → `.agents/skills` 软链发现）新建、supersede 或重编号——其契约 `ops-contract.md` §7 内嵌模板与全部规则；人工手写请复制下方模板。正文中文；id/slug/tags/frontmatter 键用英文。

> **本 README 是本目录的权威**：`ops-contract.md` 与本文冲突时以本文为准（该契约自身也如此规定）。

**核心规则**：

- **不可变，永不删除**：ADR 合入后不改实质内容。立场变化时写新 ADR 标 `supersedes`，旧条标 `superseded-by` 并移入领域节末尾「历史」小节。被完全覆盖的 ADR 也**不删除**——它记录的是「曾经那样做过、为什么、后来为什么改了」，防止未来（人或 AI）循环重提已否决方案，并保住 provenance 链。允许物理删除的仅有例外：误创建/重复、从未定稿的草稿、泄密与合规问题。允许的原地修改仅限：状态字段、锚点链接的机械修正、错别字、编号冲突重编号。
- **自包含**：结论、选项、妥协必须在文件内完整可读，不依赖外部文档才能理解；设计工坊（vault spec）、PR、讨论日期仅作 provenance 字段。
- **编号**：`ADR-NNNN` = 现存最大编号 + 1，四位零填充。并行 PR 撞号时，**后合入者在 rebase 后重新编号**，并同步修改四处：①文件名、②frontmatter `id`、③本 README 索引行、④代码中全部 `Design: ADR-NNNN` 锚点（含其它 ADR 的交叉引用）。
- **代码锚点**：承重代码处放一行英文注释 `// Design: ADR-NNNN (docs/adr/ADR-NNNN-<slug>.md)`，只放「改这里之前必须读」的位置，不铺开。
- **引用持久性**：ADR 随仓库存续，正文与 provenance **不得依赖不随仓库维护的外部设计文档编号**（如设计工坊里的 RFD-* 任务号——那些文档后期可能删除失联）。指称某项工作用**机制名 + GitHub PR 号**（如「build-frontier proof 全局验环，PR #726」）或**其它 ADR 的编号**；尚未合入的工作用机制描述，PR 合入后回填编号（属允许的机械修正）。
- **否决必须标明性质**，三类不得混写：**设计否决**（与系统的基本能力或约束冲突，永不回头，除非那个能力本身被取消）、**成本否决**（方案更优但当下改造代价不可接受，代价变化时回头）、**待评估**（本条 ADR 没有裁决它，只是记录它存在）。后两类**必须在「何时重新评估」里有对应触发条件**。不得把成本否决写成设计否决——这是最常见的自我美化，且会让后人误以为此路不通。
- **严格程度对照业界**：裁决比成熟系统更严、更精细（更强的保证、更精确的统计、更细的跟踪与退出证明、更多的限制）时，「考虑过的选项」须写明业界做法以及更严换来的明确收益；收益说不清就采用业界做法。既有 ADR 的更严立场不是新设计沿用它的理由，复核后按「不可变」规则写新 ADR supersede。硬上限与参数限制同样写明依据。判断方法见 workbench `workflow-contract.md` §2.2。
- **部分替代**：旧条仍有有效规则时保留 `status: active` / `superseded-by: null`，以 `partially-superseded-by` 与新条的 `partially-supersedes` 双向记录范围；正文历史决定不改写，索引说明仍有效的部分。
- **谱系**：业界标准 ADR（Architecture Decision Record，Nygard 2011 谱系）；本库模板为 MADR 风格的六节增强变体——「接受的妥协」与「何时重新评估」为必填节（标准模板中它们名义上属于 Consequences，实践中最常被敷衍，而它们恰是本库存在的意义）。

## 模板

```markdown
---
id: ADR-NNNN
title: "English one-line title"
domain: [domain-tag]
status: active            # active | superseded
supersedes: []
superseded-by: null
date: YYYY-MM-DD
provenance:
  - "PR: <link>"
  - "discussion: <date + topic>"
code-anchors:
  - "<path> (<symbol>)"
---

## 问题
（未来架构师会问的那个问题，一句话。检索入口。
检验：它应该是**任何人第一次接触这块代码时就会问**的问题；出现具体故障、具体修复、PR 号
或某个函数的缺陷就是跑偏了，哪怕它语法上是个问句。）

## 背景与执行事实
（**模型说明书**，不是调查记录：只写「下一个改这块代码的人必须先知道」的事实。
优先用表格承载对照关系——有哪些实体、各自扛什么、谁按什么键、哪个 API 认哪种输入、
名字与实际是否一致、失败模式是什么形状。带符号名锚点；不写会腐烂的行号。
能量化这类错误为什么反复发生的写上（例如「该转换被手写 81 次，没有 helper」）；
代码里有做对了的地方，点名它作为「改这类代码前先读它」的正例锚点。）

## 考虑过的选项
（选项必须针对**这一整类问题**，不是针对那一次修复。每个选项一段：机制、优势、代价，
并标明否决性质（设计 / 成本 / 待评估）。对照过外部系统的写明对照结论。）

## 裁决
（选了什么，以及**它固化成哪几条可复用规则**——规则要具名、能直接贴进 code review；
读者身份不同时分组，例如「开发规则」与「调试规则」。）

## 接受的妥协（诚实记录）
（为此放弃了什么、真实理由是什么——「因改动成本而非因更优」这类必须如实写。）

## 何时重新评估
（触发条件清单：负载形态、依赖成熟度、指标阈值。
每一条成本否决与待评估的选项都应在这里有对应触发条件。）
```

## 领域索引

### architecture-vocabulary

- [ADR-0352](ADR-0352-name-node-execution-connector-bindings-and-operators.md) — 节点执行怎样跨 Stage 共享，如何区分目录、连接器、取批接口和算子实例（active，部分替代 ADR-0216 执行词汇、ADR-0297 和 ADR-0331 发送事实）
- [ADR-0346](ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md) — 首次发布前如何撤下内部输入并保持当前配置诊断、有效绑定与 Iceberg 完整声明检查（active，保留退役与直接读取规则，列清单见 ADR-0351，现行声明与绑定见 ADR-0358，刷新分析错误见 ADR-0410）
- [ADR-0339](ADR-0339-name-memory-contexts-by-lifetime.md) — 如何从类型名区分长期记账、线程绑定、被动观测、算子实例和单次增长（active，补充 ADR-0297）
- [ADR-0331](ADR-0331-name-sends-by-observed-facts.md) — 如何按各层可观察的事实区分工作分派、请求发送、调用次数与发布结论（active，补充 ADR-0297，调用改称 Connector 调用，见 ADR-0352，保留各阶段的证据边界）
- [ADR-0297](ADR-0297-name-engine-concepts-by-responsibility.md) — RPC、Backend 交互、值语义和部署形态如何各自命名，以及如何阅读历史用词和保留的配置拼写（active，现行命名与外部属性契约仍有效，旧键迁移诊断由 ADR-0346 替代，诊断短读见 ADR-0352，服务路径见 ADR-0353）

### sql-test-oracles

- [ADR-0450](ADR-0450-install-scan-drivers-independently-of-computation.md) — 扫描组、共享在途上限与计算宽度为何分别确定（active）
领域哲学：SQL 期望分离精确类型、规范表示与答案来源；协议解码保持值，golden 只规定可逆文本，比较政策由测试领域显式拥有。行答案默认来自 Trino，脚本逐步声明例外；迁移须证明旧期望等价，目标端补出的类型和消歧仍是 snapshot；失败、临时旧块与原生验证缺口各自保留，不能通过重录制造通过。

- [ADR-0210](ADR-0210-sql-golden-is-canonical-rendering-of-typed-trino-results.md) — SQL golden 为何保存 Trino 类型化值的可逆规范文本、以旧期望证明迁移，并分离 snapshot 来源、临时旧块与客户端会话（active；文件格式与规范渲染继续有效，答案来源、旧块退出安排、默认行序与容差由 [ADR-0433](ADR-0433-record-sql-expectations-from-the-engine-that-owns-each-step.md) 替代）（ADR-0450 取消清单初始宽度，保留值格式）
- [ADR-0433](ADR-0433-record-sql-expectations-from-the-engine-that-owns-each-step.md) — SQL 答案由哪个引擎给出，录制和差分在出现分歧后怎样继续，行序与容差怎样决定（active，部分替代 ADR-0210 和 ADR-0231）
- [ADR-0312](ADR-0312-observe-query-details-from-the-original-statement.md) — 原语句详情、实际停止版本的 Task 摘要和可收缩的查询历史（active，部分替代 ADR-0217 的历史策略）（ADR-0335 部分替代，保留原查询历史和淘汰规则）（EXPLAIN ANALYZE 的统计期限由 [ADR-0401](ADR-0401-collect-final-statistics-in-one-job-per-execution.md) 替代，同一次停止只有一份内容的规则保留）
- [ADR-0311](ADR-0311-assert-sql-stats-on-the-original-statement.md) — SQL 用例怎样按 query id 断言终页统计、核对迁移等价性并保留进程范围的取证条件（active，部分替代 ADR-0306 的语句取证规则）

### test-capabilities

- [ADR-0324](ADR-0324-separate-observation-markers-from-development-controls.md) — 事件声明为何独立于开发控制，如何分别核对角色授权和事件交付（active）
- [ADR-0314](ADR-0314-dispatch-system-scenarios-from-native-declarations.md) — System 场景怎样声明条件、统一派发，以及怎样在启动前检查整次选集和绑定独立参照
- [ADR-0306](ADR-0306-resolve-sql-execution-conditions-per-case.md) — SQL 用例怎样声明有效条件、先验证完整选集并按实际 fixture 与控制代次调度（active，环境选择由 ADR-0323 部分替代，语句终页取证由 ADR-0311 补充）
- [ADR-0368](ADR-0368-separate-pr-checks-and-manual-regression.md) — 开发、PR 工程检查、手动默认与全量如何划分责任，模型为何只用本轮记录（active，PR 文档检查范围由 ADR-0384 部分替代）
- [ADR-0409](ADR-0409-control-memory-tests-at-original-work-boundaries.md) — 内存压力测试如何控制原工作并区分日常仲裁与物理回收（active）
- [ADR-0404](ADR-0404-keep-the-default-regression-free-of-spark.md) — 默认回归为何不依赖 Spark，哪些互操作性质只在全量验证（active）
- [ADR-0384](ADR-0384-rebuild-generated-references-on-pull-requests.md) — 生成的参考资料怎样与产品声明保持一致，PR 为何为此编译产品（active，部分替代 ADR-0368 的 PR 文档检查范围）
- [ADR-0304](ADR-0304-verify-declared-features-in-development.md) — 开发为何按功能和原生自有输入验证，以及同次调用证据与联合全量怎样分工（active，部分替代 ADR-0186，准入及模型交付范围见 ADR-0368）
- [ADR-0300](ADR-0300-declare-functional-test-membership-at-native-owners.md) — SQL 与 System 如何共用功能词表并在原生入口校验成员归属（active）
- [ADR-0311](ADR-0311-fund-complete-exchange-unit-byte-ranges.md) — 累计字节授信、输出缓冲留存背压与实际消费交付（active，部分替代 Exchange ADR-0306 的规则 3、4 及 ADR-0209 的位置授予）（出资部分由 ADR-0337 替代，保留顺序、授信和背压）（停止的发送端不再等接管证据，由 ADR-0387 更新）（准确路由与停止操作，由 ADR-0397 替代）
- [ADR-0306](ADR-0306-exchange-consumers-publish-ordered-input-prefixes.md) — 接收方为何持有线路 Unit，消费 driver 如何按原 Work 解码、合批及在实际执行边逐流交付（active，部分替代 ADR-0209 的解码位置和槽位移交）
- [ADR-0296](ADR-0296-bind-verification-evidence-to-one-run.md) — 验证如何按运行固定选择、共用准备并保存实际来源（active，部分替代 ADR-0181、ADR-0186 和 ADR-0189，准入及模型交付范围见 ADR-0368）

领域哲学：实际 debug assertions 决定开发接缝是否编入，默认开发共用主测试图与产品装配，标准 release 排除接缝；编入的能力仍须经每个实际角色启动的有限授权，准确绑定产品 owner 签发的工作身份。来源只在薄 CLI 冻结。构建事实、权限、控制结束、helper join、角色退出与资源收敛分别取证。共享测试层只提供机械能力，领域解释和生命周期仍属于原 owner。

- [ADR-0291](ADR-0291-participation-observations-follow-original-close-facts.md) — Participation 本地到期与实际收敛如何由原协议事实签发，开发输出为何独立于清理（active）
- [ADR-0204](ADR-0204-one-shot-spot-ci-and-independent-evidence.md) — 手动抢占式 CI 为何使用一次性实例与三 job，并分别记录测试、交接、算力终态与遗留资源（active）
- [ADR-0186](ADR-0186-layered-verification-and-read-only-evidence-composition.md) — 保留验证分层、原生事实、五维组合与处置规则（active；第 2、4 条关于开发 SQL/System 选择与证据的规定由 ADR-0304 部分替代，准入及模型交付范围见 ADR-0368）
- [ADR-0184](ADR-0184-native-test-execution-and-process-monitor-ownership.md) — 原生逐测试进程为何与独立 payload monitor、懒建调用租约和封闭材料汇总分工（active；部分替代 ADR-0069 的进程内 reader / Drop 所有权，机械叶子与领域边界保留）
- [ADR-0181](ADR-0181-unified-development-capabilities-and-executable-provenance.md) — 开发接缝为何按实际 cfg 编入、产品装配与主测试图共用，来源为何只在薄程序入口冻结（active；部分替代测试控制 ADR-0175 的编译排除、独立普通/控制产物与选择规则）
- [ADR-0175](ADR-0175-test-capabilities-and-finite-role-authorization.md) — 测试控制为何分离编译能力、准确角色启动授权与实际退出（active；编译与分产物规则由 ADR-0181 部分替代，准确授权、有限绑定、原期限与实际退出保留）

### runtime-filter

- [ADR-0450](ADR-0450-install-scan-drivers-independently-of-computation.md) — 扫描组、共享在途上限与计算宽度为何分别确定（active）
领域哲学：runtime filter 是保守预过滤，activation、等待和降级只影响性能，join 本体负责结果语义。SQL 和完成计划复核共用结构等待图。FE 封存可选 split feedback 等待前沿同一图检验候选，部署层独立核对绑定、发布者和载荷资格。运行时沿原期限等候或继续。

- [ADR-0481](ADR-0481-wait-for-runtime-filters-once-before-the-first-split.md) — 探测侧扫描该为过滤等多久、在哪里等，晚到的过滤还能怎样用（active，取代 ADR-0003，部分替代 ADR-0027、0209、0269、0371、计划构造版 ADR-0353 和 Iceberg 懒发现版 ADR-0406）
- [ADR-0443](ADR-0443-probe-runtime-filter-membership-in-batches.md) — 成员过滤如何批量查询并共享消费端索引，谁决定行掩码和效果（active，部分替代 ADR-0043）
- [ADR-0269](ADR-0269-cte-multicast-freezes-exact-branches.md) — 静态 activation 与可选 split feedback 等待为何共用准确的算子等待图，部署为何按原绑定、发布者和期限行事（active）
- [ADR-0426](ADR-0426-collect-join-membership-by-task.md) — 普通 Join 何时能排除探测键，广播副本无法生成产物时如何通知（active，部分替代 ADR-0391 和 ADR-0415）
- [ADR-0415](ADR-0415-deliver-runtime-filter-feedback-by-original-task.md) — 哪个 Task 向 FE 反馈过滤域，跨通道如何整份读取与确认（active，部分替代 ADR-0391 第 3 条，广播远端无产物通知见 ADR-0426）
- [ADR-0391](ADR-0391-derive-runtime-filter-completion-from-join-distribution.md) — 消费者怎样知道过滤器已经完整，等待方式、反馈和合并方式由什么决定（active，部分替代 ADR-0371／0044／0043／0027，广播向 FE 反馈由 ADR-0415 替代，分布与 BE 路由仍有效，普通 Join 覆盖单位见 ADR-0426）
- ADR-0001 — runtime filter 等待环为何静态 strict-fail，而不是靠运行时 timeout 兜底（active）
- ADR-0002 — 无结构冲突的 multicast 分支为何保持耦合反压（active，结构冲突分支由 ADR-0286 部分替代）
- [ADR-0209](ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md) — 接收授予与有序重放为何独立于严格消费和实际退出，结构等待为何共用纯算法而策略仍归 SQL（active；部分替代 ADR-0027/0208，其余规划与写入规则保留）（集合运算的探测门由 ADR-0243 细化，共享等待图与耦合背压保留）（停止不再欠对端确认，由 ADR-0387 更新）（路由关闭归接收端点，由 ADR-0397 替代）
- ADR-0027 — Runtime Filter 规划为何由 SQL 私有拥有、角色之间只交换封存 wire facts（active；等待图纯算法的物理归属由 ADR-0209 部分替代，SQL 策略与封存边界保留，覆盖条件由 ADR-0391 替代，激活方式由 ADR-0481 退役）
- ADR-0043 — Runtime Filter row/scan evaluator 为何统一由 Execution 拥有、Backend 只提供 artifact query（active，最终域载荷由 ADR-0391 退役，成员单值查询由 ADR-0443 替代）
- ADR-0044 — Runtime Filter participant 物理生命周期为何由 Backend 拥有、Execution 保留语义值与 evaluator（active，覆盖见证由 ADR-0391 替代）
- ADR-0128 — Lifecycle canonical engine is private behind typed digest APIs（active）
- [ADR-0159](ADR-0159-driver-polled-connector-scan-streams.md) — connector scan 为何由 driver 直接 poll page stream、在 scan 分支内扇出，并观察 Driver 管理的退出（active，后台文件读见 ADR-0320，协作判据见 ADR-0313）（缓冲容量规则见 ADR-0365）（退出入口与唤醒，由 ADR-0387 更新）（ADR-0450 仅替代单流扇出和过滤位置，保留 Driver 轮询与退出）
- [ADR-0320](ADR-0320-cancel-scan-reads-without-waiting-for-file-io.md) — split 关闭时取消文件读，后台读的槽位和缓冲沿实际 future 释放（active，部分替代 ADR-0159／0218）。

#### 历史

- [ADR-0188](ADR-0188-optional-pr-validation-and-formal-admission.md) — PR 完整反馈为何以独立非必需检查展示真实状态，并与正式准入共用执行步骤（superseded by ADR-0368）
- [ADR-0189](ADR-0189-merge-queue-admission-and-current-attempt-evidence.md) — 合入队列准入为何绑定指定执行上下文、显式启用范围与当前批次证据（superseded by ADR-0368）

- [ADR-0003](ADR-0003-rf-activation-blocking-default-live-targeted.md) — BE 消费者为何默认阻塞等待过滤（superseded → ADR-0481）
- ADR-0114 — participant 分类为何以载荷为唯一权威表示，删除自证式派生的 participant_roles 字段（superseded → ADR-0135）
- ADR-0041 — Runtime Filter scan-domain 评估为何由 Execution 拥有、Core 只提供中立 artifact capability（superseded → ADR-0043）
- ADR-0076 — Runtime Filter terminal observation 为何由 Backend participant 有界聚合、并仅经 typed QLC contribution 出域（superseded → ADR-0078）
- ADR-0078 — Runtime Filter terminal observation 为何只作观测，且以 P0/P1/P2 查询终止契约交付（superseded → ADR-0106）
- ADR-0106 — Native wire 分层、terminal content identity 与 Backend RF correctness owner（superseded → ADR-0113）
- ADR-0113 — Native wire 为何删除消息自证 digest、只保留跨消息引用与格式边界 fence（superseded → ADR-0126）
- ADR-0126 — Terminal delivery 为何以 participant attempt identity 而非 payload content identity 定位（superseded → ADR-0127）
- ADR-0127 — participant attempt identity 如何围栏 immutable Stage admission（superseded → ADR-0128）
- ADR-0053 — MV snapshot change window 复用 exact-generation scan planning（superseded → ADR-0114）
- ADR-0039 — scan unit 的 immutable、bounded physical domain facts（superseded → ADR-0114）
- ADR-0034 — cluster composite split 与 Backend local scan unit 的两级生命周期（superseded → ADR-0114）

### join-execution

- [ADR-0487](ADR-0487-rank-nearest-candidates-by-left-occurrence.md) — NEAREST 如何按左行实例选取一条完整候选，保留子查询、补空与排序语义（active）
- [ADR-0473](ADR-0473-plan-subqueries-at-their-consuming-relation.md) — 子查询在哪一层计算，成员比较如何区分用途，相关分区怎样保留完整候选（active，部分替代 ADR-0250、ADR-0270、ADR-0327）
- [ADR-0471](ADR-0471-build-either-side-of-preserving-joins.md) — 半连接、反连接和左右外连接可以由哪一侧建表，何时能广播或过滤，一行命中后省去什么（active）
- [ADR-0357](ADR-0357-separate-call-arity-scalar-demand-and-relational-probes.md) — 调用宽度、标量选行与子查询探测如何分别决定合法性和错误范围（active，部分替代 ADR-0255 和 ADR-0288）
- [ADR-0288](ADR-0288-json-relations-use-canonical-keys-and-original-representatives.md) — JSON 关系为何共用同一规范键、并按真实输入元组交付分组代表（active，外层条件保护探测的规则由 ADR-0357 部分替代，保留规范键、分组和 FILTER）
- [ADR-0255](ADR-0255-collection-calls-and-relational-sequence.md) — 不相关复合 IN 如何用实际左右关系、普通等值和可空标记保留三值（active，外层条件保护探测的规则由 ADR-0357 部分替代，保留集合定型和复合等值）
- [ADR-0250](ADR-0250-standard-numeric-operator-semantics.md) — 冻结的键匹配如何保留普通浮点谓词、空值安全等值、成员资格和原需用范围（active）（[ADR-0473](ADR-0473-plan-subqueries-at-their-consuming-relation.md) 部分替代，保留算术和普通浮点连接）

领域哲学：join 的行拓扑（key → 枚举该 key 全部 build 行 + gather 物化）与聚合状态不同，分别归原消费者；实例内键相等类、typed 读取与 bulk 构建共享唯一索引。速度来自算法与数据布局（直接寻址、合并列存、选择向量、membership 零枚举、整列直发），不来自手写 SIMD。受支持 join 类型、null-safe 等值与残差谓词的独立结果必须保留；尚未支持的准确拒绝及既有隔离分别记录，不能冒充成功或正式准入。

- [ADR-0223](ADR-0223-result-content-identity-and-deterministic-fingerprints.md) — 内容身份为何逐列显式选择、NaN 规范化与首次接纳代表为何分开、确定指纹为何只作证据并由原 owner 判定适用资格（active；补充 ADR-0205，限当前准入支持面）
- [ADR-0287](ADR-0287-native-variant-value-and-relation-contract.md) — VARIANT 的受检值、SQL 表达式、分布式关系键与 Trino 结果怎样共用原事实（active，部分替代 ADR-0273）
- [ADR-0273](ADR-0273-native-json-values-and-binary-membership-keys.md) — JSON v1 值、原生载体、Binary membership 键与 Iceberg 目标准入（active，值格式由 ADR-0287 部分替代，InternalScalar 接收端由 ADR-0325 退役，Functions 与 Exchange 保留）
- [ADR-0220](ADR-0220-canonical-json-membership-and-utc-variant-timestamps.md) — JSON membership为何共用规范键与哈希null-aware LeftMark、JSON与VARIANT为何分析期隔离、Variant时间戳为何纯UTC渲染（active；补充ADR-0212的mark输出，原join生命周期保留）；483 JSON 等值由 ADR-0273 部分替代)
- [ADR-0212](ADR-0212-shared-join-stages-and-exact-demand-retirement.md) — SharedBuild 为何分开 E/F/Q/T、原 K 工作、准确需求与 data-only 发布，并以增量候选和独立 tail 维持正常退休（active；部分替代 ADR-0004 的单 Chunk/整批选择向量/拒绝增量 cursor，补充 ADR-0205 的推进与 assignment 交接）（共享阶段件的归属与参数化由 ADR-0243 修订，原 join 需求和退休规则保留）（键索引的归类、领取与等待见 ADR-0469）
- [ADR-0205](ADR-0205-shared-local-key-index-and-consumer-row-topology.md) — 实例内键相等类为何共用唯一索引、bulk 工作与完成协议为何分开，而 join 行关系与聚合状态仍归原消费者（active；部分替代 ADR-0004 的索引分家裁决；推进结果、调用方唤醒和范围 assignment 由 ADR-0212 补充，内容政策与指纹由 ADR-0223 补充；片段合并与 frontier 由 ADR-0469 部分替代）
- ADR-0004 — hash join 执行核心为何保留专有行拓扑与 selection/gather，且不写显式 SIMD（active；索引分家与旧 method 前提由 ADR-0205 部分替代；单 Chunk、整批选择向量和拒绝增量 cursor 由 ADR-0212 部分替代，行拓扑与正确性要求保留）

### pipeline-execution

- [ADR-0479](ADR-0479-wrap-grouped-aggregates-for-distinct-input.md) — 分组聚合的 DISTINCT 由谁去重，新增聚合时怎样表态，包装的调用为何只有单阶段（active）
- [ADR-0475](ADR-0475-merge-ordered-lanes-inside-each-task.md) — 全局有序怎样分摊到各 Worker 和 Task 内的各路，再由谁合成一条有序流（active，部分替代 ADR-0162 的全局排序工作集集中）
- [ADR-0469](ADR-0469-build-key-indexes-from-routed-pages.md) — 多个 Driver 怎样按整页归类、按分区各自建表，每行的键编号为何要带显式行号交付（active，部分替代 ADR-0205 的片段合并和 ADR-0212 的路由游标规则）
- [ADR-0467](ADR-0467-complete-aggregate-groups-on-every-driver-of-a-task.md) — 完整分组在 Task 内由哪个 Driver 完成，本地选路为何独立于远端选路，直接供数的写者怎样随之变多（active）
- [ADR-0461](ADR-0461-reuse-strict-winners-for-distinct-extrema-windows.md) — 布尔与极值窗口何时可复用普通折叠及如何保留首个胜者（active）
- [ADR-0454](ADR-0454-keep-numeric-aggregate-order-and-result-types.md) — 数值窗口如何按帧判重并保持分组、窗口和物化视图的返回类型与溢出语义（active）
- [ADR-0453](ADR-0453-bind-statistical-arguments-before-window-deduplication.md) — 统计窗口何时转换实参、按整对判重和重建离差（active）
- [ADR-0450](ADR-0450-install-scan-drivers-independently-of-computation.md) — 扫描组、共享在途上限与计算宽度为何分别确定（active）
- [ADR-0438](ADR-0438-keep-boundary-peers-by-rank-in-topn.md) — FETCH FIRST WITH TIES 为何按 rank 保留候选，哪些 TopN 优化可以沿用、哪些必须停用（active）
- [ADR-0437](ADR-0437-start-empty-groups-in-the-stage-that-reads-rows.md) — 空的分组集合没有输入时由谁产出一行，多个 Task 怎样只留一行（active）
- [ADR-0436](ADR-0436-settle-all-set-operations-on-the-left-rows.md) — INTERSECT ALL 与 EXCEPT ALL 为何保留左侧的行，次数由谁统计、怎样逐行结算（active，部分替代 ADR-0243 对 ALL 的拒绝）
- [ADR-0422](ADR-0422-seal-unordered-gather-inputs-per-driver.md) — 普通无序 Gather 为何按 driver 封出非空输入，发送组何时可以结束（active，部分替代 ADR-0319）
- [ADR-0420](ADR-0420-merge-stable-segments-and-gather-ordered-pages.md) — 本地排序怎样分段、增量保留排名候选并按已确认的行地址交付有序页（active，部分替代 ADR-0236 的排名实现）
- [ADR-0431](ADR-0431-plan-window-partitions-and-local-order-before-binding.md) — 窗口何时沿用分区和顺序，何时按 lane 独立编号或补排（active，部分替代 ADR-0236 第 2 条）
- [ADR-0433](ADR-0433-validate-values-at-input-and-constraint-boundaries.md) — 一批值在哪里必须检查类型和非空要求，在哪里可以直接使用（active，部分替代 ADR-0331 字节布局规则 2）
- [ADR-0430](ADR-0430-count-distinct-values-in-retained-window-frames.md) — 窗口去重计数如何按活跃键次数撤回、处理排除并释放历史（active）
- [ADR-0427](ADR-0427-advance-windows-by-row-and-frame-readiness.md) — 按窗口组预投影，按行及帧就绪推进、按列释放和按页交付（active，部分替代 ADR-0274、窗口帧版 ADR-0401、排序版 ADR-0406 和数值直方图版 ADR-0417）
- [ADR-0406](ADR-0406-share-typed-ordering-and-preserve-window-frames.md) — 排序、窗口和聚合怎样共用类型化顺序，交换后怎样补排，哪些移动帧可以撤回（active，部分替代 ADR-0364 和窗口帧版 ADR-0401，第 6 条的排除更新见 ADR-0427）
- [ADR-0401](ADR-0401-evaluate-typed-window-frame-inputs-once.md) — 窗口如何共享逐行边界、同伴与排除后的保留位置（active，规则 4 的连续帧更新由 ADR-0406 扩展，第 4 条的排除更新见 ADR-0427）
- [ADR-0378](ADR-0378-run-worker-node-executions-with-one-writer.md) — Task 如何在同一执行作业里准备、启动、报告停止并退还资源（active，承接 ADR-0211 剩余的 BE 职责）
- [ADR-0393](ADR-0393-encode-root-results-on-the-driver-and-decide-reads-in-the-channel.md) — 查询结果由谁编码，段在哪里切开，读取和确认由谁裁决，节点释放时等谁（active，部分替代 ADR-0340、ADR-0365、ADR-0187 和算子退出 ADR-0387）
- [ADR-0387](ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md) — 算子怎样退出，停止时等谁，没有启动的 Runner 归谁（active，部分替代 ADR-0311、ADR-0159、ADR-0209、工作凭证 ADR-0218 和 ADR-0340）（Root 输出没有后台工作，由 ADR-0393 更新）（停止通知由 ADR-0397 删除）
- [ADR-0397](ADR-0397-own-exchange-receive-endpoints-by-node-execution.md) — Exchange 数据到达时谁判断收不收，关闭后谁回答重发，发送端停止为何不通知对端（active，部分替代 ADR-0209、Exchange ADR-0311 和算子退出 ADR-0387）
- [ADR-0370](ADR-0370-batch-operator-output-under-finite-demand.md) — 局部算子如何按有限需求交付、在复制前选段并保持原错误与范围交接（active，部分替代 ADR-0313 规则 9 的前缀交付）
- [ADR-0365](ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md) — 本地交换、远端输出和 Root 如何按留存字节暂停新输入，确认和池恢复各自唤醒什么工作（active）（Root 编码与续写由 ADR-0393 更新）

- [ADR-0402](ADR-0402-separate-public-hyperloglog-values-from-aggregate-state.md) — 按日保存的 HyperLogLog 怎样跨引擎合并，怎样保留空组和空摘要的区别（active）
- [ADR-0417](ADR-0417-preserve-numeric-histogram-compaction-across-window-frames.md) — 数值直方图怎样逐帧保留压缩结果（active，第 2 条的快照保管期由 ADR-0427 替代）
- [ADR-0403](ADR-0403-preserve-qdigest-input-domains-and-snapshot-time-dependent-window-results.md) — QDigest 怎样保留输入域，带衰减的合并窗口怎样保持布局和输出一致（active）
- [ADR-0418](ADR-0418-preserve-tdigest-merge-inputs-and-batch-interpolation.md) — TDigest 怎样保留外来摘要参数与整行插值行为（active）
- [ADR-0419](ADR-0419-preserve-setdigest-sampling-and-merge-order.md) — SetDigest 如何保留采样与合并顺序（active）
- [ADR-0364](ADR-0364-preserve-grouping-before-pruning-aggregate-order.md) — 删除调用内排序前怎样保留分组行数并独立判定阶段合并（active，部分替代 ADR-0274，规则 3 和移动帧代价由 ADR-0406 更新）
- [ADR-0367](ADR-0367-resume-operator-growth-and-retain-shared-build-memory.md) — 算子怎样在换表、状态新块和建表阶段恢复同一笔增长，以及共享表怎样保留记账归属（active，补充 ADR-0205、0212、0318、0337、0339、0341 和 0345）
- [ADR-0361](ADR-0361-assemble-local-pipelines-and-transfer-prepared-drivers.md) — 如何装配单父深树、按实际布局取列，并将整批 driver 交给共享执行器（active）
- [ADR-0359](ADR-0359-keep-legacy-json-paths-typed-and-numeric-spellings-separate.md) — 传统 JSON 如何按需读取原文、保留路径类型，并分开数字拼写与计算值（active）
- [ADR-0337](ADR-0337-account-query-growth-before-allocation.md) — 查询增长先记账、真实分配抵扣、算子峰值和独立的传输窗口（active，部分替代 ADR-0318、ADR-0197 和 Exchange ADR-0311）（缓冲容量规则见 ADR-0365）
- [ADR-0333](ADR-0333-bind-nested-operations-and-call-protocols-per-overload.md) — 同名标量和高阶重载如何确定调用协议、嵌套操作与分配宿主（active，细化 ADR-0322）
- [ADR-0356](ADR-0356-freeze-temporal-template-language-and-year-window.md) — 日期模板如何按语句冻结语言和两位年份，按原值取地区名称，并约束跨会话复用（active，细化 ADR-0332）
- [ADR-0332](ADR-0332-bind-hidden-scalars-by-purpose-and-freeze-their-environment.md) — 如何在同一登记中区分普通重载与精确用途，冻结语句环境并处理 DATE 越界（active，细化 ADR-0322，部分替代 ADR-0256）
- [ADR-0330](ADR-0330-commit-nested-scalar-output-at-the-parent-row.md) — 嵌套标量函数如何核对同型复制、按父行撤回子项并保留借用来源（active）
- [ADR-0331](ADR-0331-separate-byte-layout-admission-row-demand-and-materialization.md) — 标量字节值如何按已选布局准入、按严格位置确定需求、按真实输出核对容量与字典复用（active，已绑定实参的逐批复查由 ADR-0432 替代，严格位置规则保留）
- [ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) — 各函数族如何一次登记签名、效应、依赖与实现，按原重载传递身份、诊断及聚合语义（active，受检安装见 ADR-0285，第 5 条中普通未知调用的诊断顺序由 ADR-0348 替代，重载选择、参数上限和排序规则保留）
- [ADR-0459](ADR-0459-merge-ordered-exchange-inputs-before-the-final-window.md) — 归并接收端怎样取得每路必要头，按有序位置交付并在截断后仅关闭独占输入（active，扩展 ADR-0311 的共享信用）
- [ADR-0434](ADR-0434-split-oversized-exchange-batches-before-encoding.md) — 发送端为何先按已知字节切开超限批次，再由编码长度复核（active，部分替代 ADR-0363 第 1 条的切分时机）
- [ADR-0363](ADR-0363-let-exchange-receivers-bound-delivery.md) — 生产端如何独立切批，接收端如何给出合包目标并执行投递上限（active，部分替代 ADR-0319 第 4 条，首次切分的时机见 ADR-0434）
- [ADR-0319](ADR-0319-share-partitioned-output-batches.md) — Exchange 如何按目的流和顺序要求积累、共享广播载荷并逐步刷尾（active，细化 ADR-0313 的发送收尾粒度，重切条件由 ADR-0363 替代，普通无序 Gather 的构建器与封批见 ADR-0422，流协调与其他分发规则保留）
- [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md) — Driver 为何在实际步界按时间片让出，工作页、原等待和输出批边界如何保持（active，部分替代 ADR-0187／0159／0248 的调度协作条款与 ADR-0307 的作用域、结清页和排空时点，规则 9 的前缀交付见 ADR-0370，其余调度与排空责任保留）
- [ADR-0307](ADR-0307-memory-waits-follow-original-work-and-step-boundaries.md) — 原 Work 的内存等待如何退出作用域、定向唤醒和保留源头排空（active，部分替代 ADR-0239 的 Execution 标量出资；按步检查和结清页见 [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)）
- [ADR-0293](ADR-0293-partial-limits-pair-with-exclusive-demand-driven-gathers.md) — 无序 LIMIT 如何证明独占 Gather 的直接配对、在每个发送 Task 限行，并按准确需求交付尾批或撤回（active，保留独占交付、观测和撤回，生成与直接检查见 ADR-0353）
- [ADR-0285](ADR-0285-checked-function-installations-own-execution-admission.md) — 实际受检注册怎样与应装声明对账，并让 FE 准入与 BE 准备使用同一封存（active，承接 ADR-0185 的独立安装证据；部署兼容材料按 ADR-0295；新 builtin 的登记由 [ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) 细化）
- [ADR-0462](ADR-0462-include-retained-order-keys-in-window-distinct.md) — 窗口 DISTINCT 如何按逻辑实参和保留的函数排序键选取代表行（active，部分替代 ADR-0274 第 1 条）
- [ADR-0274](ADR-0274-window-setup-precedes-tracked-batch-output.md) — 窗口调用怎样核对原重载，在需求前完成必需检查并按实际布局和预算发射（active，第 1 条有序窗口的去重见 ADR-0462，无序窗口聚合的排序处理见 ADR-0364，第 2 条的投影与首发时序见 ADR-0427）
- [ADR-0278](ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md) — ContentApply 按实际参与位置核对删除汇总和计划输入覆盖（active，第 6 条的同句重算由 ADR-0329 替代，跨语句重放等由 ADR-0333 替代）
- [ADR-0286](ADR-0286-retained-cte-output-breaks-structural-waits.md) — 共享 CTE 如何按准确等待边冻结生产侧留存，并让发送和退出独立推进（active，部分替代 ADR-0002，落实 ADR-0209 的选项 6）
- [ADR-0269](ADR-0269-cte-multicast-freezes-exact-branches.md) — 共享 CTE 为何逐分支绑定既有 stream sink，撤回、End、实际退出与共享 backing 如何分工（active）
- [ADR-0248](ADR-0248-parquet-reader-sizing-and-scan-output-policy.md) — Parquet 读取规模和扫描输出为何各有作者，完整前缀、来源持有和合作调度如何交接（active，替代 ADR-0014 的批预算与会话属性 ADR-0222 的读设置传递阶段安排，Driver 调度协作见 [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)）
- [ADR-0252](ADR-0252-trino-casts-and-row-error-scopes.md) — Trino 转换语境、完整类型与选中行错误作用域如何在编译、折叠和执行中保持一致（active，转换和错误作用域仍有效，存量退役数值身份的读取由 ADR-0346 替代）
- [ADR-0245](ADR-0245-scalar-typing-finalizes-the-original-overload.md) — 表达式层为何在转换后以原重载定稿，语句准入、实际端口和两套入口如何交接（active）
- [ADR-0244](ADR-0244-operators-are-identified-catalogue-functions.md) — 隐藏目录函数为何按身份表示运算符，如何沿普通调用迁移、渲染和折叠（active；部分替代 ADR-0242 的取负范围）
- [ADR-0243](ADR-0243-set-operation-shared-stages-and-exactly-once-placement.md) — DISTINCT 集合运算为何共享阶段件、每个探测只等待构建，以及 Handoff 如何证明需求结束（active，部分修订 ADR-0209／0212，ALL 见 ADR-0436）
- [ADR-0242](ADR-0242-constant-folding-compiles-expression-units.md) — 常量折叠为何逐节点使用同一表达式单元、缓存结果并在规划期保留原失败语义，标量调用事实为何归表达式层（active；部分替代 ADR-0100、折叠 ADR-0191 与 ADR-0238，承接求值器 ADR-0239 的单节点入口退役条件；取负按 ADR-0244 进入普通调用折叠范围）
- [ADR-0239](ADR-0239-expression-evaluation-and-host-admission.md) — 表达式层为何共用编译与求值，如何由求值器撰写唯一调用协议并由宿主提供准入与保管（active；已接入生产路径，部分替代 ADR-0238 中求值器暂留 Execution 的安排；单节点折叠的退役条件由 ADR-0242 承接）
- [ADR-0238](ADR-0238-self-contained-expression-units-and-explicit-environments.md) — 表达式为何按自包含单元携带端口、根与调用事实，并把共享环境、关系调用和纯编译留在准确 owner（active；节点、wire 27 和编译路径已接入，求值器暂留 Execution 由 ADR-0239 部分替代，标量调用撰写所有权由 ADR-0242 部分替代）

领域哲学：查询 pipeline 的 CPU 推进只有一个执行者——driver 池。任何算子（包括 scan 这类 I/O 源）等待时都以 Pending 与可观察的唤醒交还线程，而不是占着线程阻塞或另建执行器；远端 I/O 由独立 I/O runtime 执行，driver 只 await 受管结果。Driver 在有下一项可执行工作时按时间片主动让出，算子在 R3 工作页内保留可恢复位置。结束以观察到的真实退出为准：close 只观察，丢弃观察者不转移责任，所有 pending finish 只有一个事件入口。并行度声明必须是事实——声明的 DOP 与实际不符时在声明处兑现，而不是让下游逐处补边界。

- [ADR-0223](ADR-0223-result-content-identity-and-deterministic-fingerprints.md) — 内容身份为何逐列显式选择、NaN 规范化与首次接纳代表为何分开、确定指纹为何只作证据并由原 owner 判定适用资格（active；补充 ADR-0205，限当前准入支持面）
- [ADR-0222](ADR-0222-typed-task-summaries-and-per-kind-completion.md) — summary 为何按封闭种类声明准确作者、先冻结贡献单位、逐种类公平归并并独立核对 Root 与 Task 完成（active；补充 ADR-0206/0208，原发布、严格消费与真实退出保留；生产节点作者一项由 ADR-0278 部分替代）
- [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) — 语句准入、终页交付和实际作业各由谁收尾，如何在同一期限内排空（active）
- [ADR-0221](ADR-0221-schema-free-online-units-and-prepared-layout-recipes.md) — 在线数据为何在准备期冻结完整布局、只传独立标准批次，并分开物理NULL、逻辑requiredness、原预算与真实线程退出（active；补充ADR-0209，普通root IPC保持）（COW 结果用途与编码由 ADR-0233 部分替代，共享 NRU1/BatchRecipe 与原 root IPC 保留）
- [ADR-0212](ADR-0212-shared-join-stages-and-exact-demand-retirement.md) — 本地 join 为何以实际 E/F/Q/T 与原 K 分区分别推进、仅 T>0 安装 Handoff，并分开正常退休与 Task 原因（active）（共享阶段件的归属与参数化由 ADR-0243 修订，原 join 需求和退休规则保留）（键索引的归类、领取与等待见 ADR-0469）
- [ADR-0206](ADR-0206-frozen-write-placement-and-task-completion-assembly.md) — change-stream 写入为何从同一冻结图独立绑定放置、实际 driver、准确 summary 来源和 strict 成功尾部，再交原 FE publication（active；补充 ADR-0208 与 ADR-0198，不替代 Provider 或发布 owner）
- [ADR-0209](ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md) — push exchange 为何先授予再接管、有序重放，消费与实际退出为何分开，等待图为何只有一个算法（active；部分替代 ADR-0027/0208，保留耦合 multicast 与原治理）（集合运算的探测门由 ADR-0243 细化，共享等待图与耦合背压保留）（停止不再欠对端确认，由 ADR-0387 更新）（路由关闭归接收端点，由 ADR-0397 替代）
- [ADR-0458](ADR-0458-route-ordered-merge-actions-by-target-position.md) — MERGE 如何按目标位置汇合，按子句判重并分别计算动作数和旧位置发送次数（active，部分替代 ADR-0219）
- [ADR-0208](ADR-0208-logical-write-counts-and-strict-stream-delivery.md) — 逻辑写计数、物理分布与严格消费为何各守独立契约，summary与writer结果为何公平推进（active；当前装配由 ADR-0206 补充，不重放传输的阶段规则由 ADR-0209 部分替代，其余写入规则保留）

- [ADR-0192](ADR-0192-provider-work-units-share-one-runtime-split-path.md) — Provider 工作单元为何统一走 runtime split，单例提示为何只影响放置，分布聚合与恢复为何各守原 owner（active）
- [ADR-0191](ADR-0191-frozen-fold-facts-and-shared-compiled-evaluation.md) — 折叠为何保留真实 binding、共享转换与 typed 失败，兼容材料为何只保留真实 owner（active；COW 专属声明、物化与赋值接缝由 ADR-0233 部分替代；专用折叠请求、FE 投影与单节点入口由 ADR-0242 部分替代）
- [ADR-0193](ADR-0193-task-conclusion-proposals-and-settled-points.md) — Task 如何交接提议并由唯一写者裁决（active，部分替代 ADR-0187。单一结论、原始失败与封存前的细化仍有效，原结算屏障和因果交接见 ADR-0378）
- [ADR-0187](ADR-0187-receiver-owned-steps-and-single-task-conclusion.md) — 接收方为何接受后准备、领域失败为何贯穿唯一 Task 结论，并由原 owner 继续观察真实退出（active；仅部分替代 ADR-0095 对已知非 Analyze 执行事实的不透明化，Analyze code/span 与历史 MV 边界保留；规则 5 的隐含同步收据由 ADR-0193 部分替代，单一接受事务、细化及其余规则保留，Driver 调度协作见 [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)）（Root 输入许可由 ADR-0393 撤下）
- [ADR-0185](ADR-0185-compiled-packages-are-the-sole-static-plan-path.md) — 静态计划为何只走 compiled package，能力缺口为何以准确拒绝与完整失败账交接，最终为何仍须全量清账（active；部署兼容材料由 ADR-0295 部分替代，compiled package 路径与自报保留）
- [ADR-0159](ADR-0159-driver-polled-connector-scan-streams.md) — connector scan 为何由 driver 直接 poll page stream、在 scan 分支内扇出，并观察 Driver 管理的退出（active，后台文件读见 ADR-0320，协作判据见 ADR-0313）（缓冲容量规则见 ADR-0365）（退出入口与唤醒，由 ADR-0387 更新）（ADR-0450 仅替代单流扇出和过滤位置，保留 Driver 轮询与退出）

#### 历史

- [ADR-0218](ADR-0218-work-credentials-and-credentialed-entries.md) — 工作凭证与启动入口（由 [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 替代）
- [ADR-0211](ADR-0211-deterministic-control-runtime-and-task-ownership.md) — 共同控制运行时如何保管工作与终态记录（superseded → [ADR-0378](ADR-0378-run-worker-node-executions-with-one-writer.md)，FE 调度见 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md)）

### low-cardinality

领域哲学：编码是执行载体的自描述物理属性，不是 plan 必须背书的正确性契约。correctness 由载体保证——`Dictionary(Int32, Utf8)` 自描述 + 算子入口 hydrate 兜底，算子不认识编码时的默认后果必须是「慢」而非「错」（fail-safe，不是 fail-open）；plan/元数据层只声明快路径资格，误判最坏是少一次加速。lake-native（不拥有数据、无内表）是前提约束：引擎侧不建表级全局字典，FE-compatible 全局字典执行是隔离的协议侧支。

- [ADR-0284](ADR-0284-freeze-ordinary-byte-values-as-views.md) — 普通字符与变长二进制为何冻结为 view，布局、来源、在线单元与外部格式由谁负责（active，部分替代 ADR-0247/0248）
- [ADR-0247](ADR-0247-footer-derived-parquet-reader-representation.md) — 读取为何只从可信 footer 导出局部解码表示，顶层整列块字典如何保留值身份（active，使用 supplied schema 的边界部分替代 ADR-0213，开发布局选择与默认 offsets 由 ADR-0284 替代）。ADR-0336 替代共享缓存条款，保留扫描内解释和表示要求。
- [ADR-0005](ADR-0005-low-cardinality-runtime-carrier-first.md) — 低基数编码为何运行时载体优先，并按实际消费能力展开（active，Iceberg 按绑定用途与 footer 证据选择载体的边界见 ADR-0247）
- [ADR-0195](ADR-0195-public-value-access-and-construction.md) — 公共值算法为何分离解码计算与存储、保持原始坐标，并由实际调用 owner 掌握转换生命周期和资源控制（active）

### provider-spi

- [ADR-0503](ADR-0503-opt-in-to-complete-partition-tuples-for-metadata-aggregations.md) — 哪些聚合可以直接使用 Hive 的完整分区元组，空分区如何影响结果（active）
- [ADR-0486](ADR-0486-bind-native-historical-selections.md) — Paimon 如何按请求类型固定历史字段、快照与主体授权（active）
- [ADR-0485](ADR-0485-carry-paimon-splits-with-frozen-read-recipes.md) — Paimon 如何固定读取配方并跨角色传递完整 SDK 分片（active）
- [ADR-0484](ADR-0484-route-paimon-reads-through-host-storage.md) — Paimon 如何在角色本地授权仓库读取、控制范围请求和复用有代际证明的磁盘页（active）
- [ADR-0483](ADR-0483-bound-paimon-reader-dependency-patches.md) — Paimon 如何限定两个 Rust 依赖补丁、保持宿主传输策略并按包退出（active，部分替代 ADR-0204 和 ADR-0170，保留授权与分布式验收要求）

- [ADR-0477](ADR-0477-keep-column-statistics-through-schema-changes.md) — 表结构改动后 ANALYZE 按哪份定义选列，旧摘要怎样继续使用（active，部分替代 ADR-0388）
- [ADR-0463](ADR-0463-authorize-catalog-routines-before-remote-preparation.md) — 如何在远端预备前检查目录表函数权限，并在原语句记录过程效果（active）
- [ADR-0468](ADR-0468-scope-mysql-login-overrides-to-one-statement.md) — MySQL 查询凭据如何按目录交给读写节点并随原语句释放（active）
- [ADR-0465](ADR-0465-track-mysql-row-effects-before-publication.md) — MySQL 如何在修改前选择完整命令或主键路径，失败时如何报告已生效批次和未知效果（active）
- [ADR-0464](ADR-0464-import-confirmed-mysql-writers.md) — MySQL 写端如何暂存，协调节点如何筛选、导入和补偿公开目标（active）
- [ADR-0460](ADR-0460-negotiate-relations-before-search-and-on-the-selected-tree.md) — 如何在逻辑改写后和选定连接树上分两轮协商关系（active）
- [ADR-0459](ADR-0459-stream-current-mysql-reads.md) — MySQL 如何按当前表绑定枚举一个 Split 并按需交付结果（active）
- [ADR-0458](ADR-0458-bind-mysql-metadata-per-statement.md) — 静态 MySQL 目录如何共享远端事实并逐句决定公开列（active）
- [ADR-0453](ADR-0453-compose-relations-inside-sql-connectors.md) — 关系型 Connector 怎样保留列绑定、操作顺序和参数，MySQL 如何隔离连接并中止读取（active）
- [ADR-0451](ADR-0451-publish-materialized-view-inputs-by-occurrence.md) — 物化视图按引用位置选择来源，按展开路径授权，按表发布单快照并重开（active）
- [ADR-0450](ADR-0450-install-scan-drivers-independently-of-computation.md) — 扫描组、共享在途上限与计算宽度为何分别确定（active）
- [ADR-0423](ADR-0423-compare-iceberg-endpoints-once-and-recheck-frozen-descriptors.md) — Iceberg 如何按依赖次序比较两个端点，复核冻结描述并按需切分差异（active，部分替代 ADR-0207、ADR-0271 及 Iceberg 版 ADR-0406 的刷新读取条款）
- [ADR-0453](ADR-0453-bind-iceberg-row-changes-to-the-target-version.md) — Iceberg 行变更如何绑定目标版本和赋值位置，升级旧行怎样继承序列号（active，部分替代 ADR-0219、ADR-0233）
- [ADR-0459](ADR-0459-interpret-iceberg-temporal-values-by-source.md) — Iceberg 如何按文件、分区或默认值解释时间，并据此确定统计和裁剪边界（active）
- [ADR-0411](ADR-0411-maintain-owned-iceberg-storage-through-the-public-materialized-view.md) — 如何通过公开物化视图授权、确认存储归属并逐表执行 Iceberg 维护（active）
- [ADR-0421](ADR-0421-expire-owned-iceberg-snapshots-after-refresh.md) — 刷新后如何选择原物理表、按批量过期快照并在原语句中核实与回收（active）
- [ADR-0408](ADR-0408-reclaim-expired-iceberg-files-by-physical-reference.md) — Iceberg 过期后怎样按物理引用保护文件，在原语句期限内逐批授权删除（active，部分取代 ADR-0179 第 4、7 条）
- [ADR-0406](ADR-0406-discover-iceberg-files-while-splits-are-consumed.md) — Iceberg 扫描何时交出首批 split，后续清单怎样预读，动态过滤怎样裁清单（active，部分替代 Iceberg 版 ADR-0298 的打开时读完，保留普通扫描与指定文件规则，已准备 Delta 见 ADR-0423）
- [ADR-0412](ADR-0412-publish-development-catalogs-after-materialization.md) — 开发目录何时公开，删除和重建如何影响正在绑定与已绑定的读者（active，部分替代 ADR-0343 第 2 条与 ADR-0130 的首次装载回执）
- [ADR-0400](ADR-0400-read-iceberg-manifests-in-parallel-per-catalog-generation.md) — FE 怎样并行读取 Iceberg 清单，并发由谁限制，结果和错误为何与逐份读取一致（active，部分替代 Iceberg 版 ADR-0298 的逐份记账次序）
- [ADR-0387](ADR-0387-project-iceberg-partitions-once-per-spec-from-writer-semantics.md) — Iceberg 清单、文件与元数据 DELETE 如何共用一份按写入语义换算的分区投影，整文件命中为何由反面证明（active，补充 ADR-0260、ADR-0298 与 ADR-0348）
- [ADR-0380](ADR-0380-keep-mutation-plans-in-the-statement-and-share-writer-preparation.md) — 语句持有变更计划和提交证据，Task 共享写入准备，按实际消息和内存处理载荷（active，部分替代 ADR-0024、ADR-0156、ADR-0271）
- [ADR-0375](ADR-0375-share-scan-payloads-and-freeze-predicates-by-use.md) — 同一扫描共享表和视图载荷，按使用方需要保留公开域，Iceberg 单点只编码一个值（active）

- [ADR-0358](ADR-0358-separate-iceberg-column-declarations-from-distinct-state.md) — Iceberg 窄整数声明、读取绑定与去重状态怎样独立演进（active，部分替代 ADR-0182、ADR-0346、ADR-0249）

- [ADR-0348](ADR-0348-prune-iceberg-files-with-typed-domains.md) — Iceberg 如何按源字段和完整列域排除文件，并区分静态与动态裁剪（active，部分替代 ADR-0018）

- [ADR-0347](ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md) — Iceberg 等值索引为何按扫描共享，FE 怎样依据 BE 节点进展交付大型 split（active，部分替代 ADR-0156、0164、0227、0315。第 6 条的窗口与等待由 [ADR-0390](ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md) 部分替代，保留 64 MiB、软阈值与回执单独结算）
- [ADR-0351](ADR-0351-isolate-iceberg-base-table-failures-in-column-listings.md) — Iceberg 列清单为何整表校验并按表省略，直接查看定义时怎样还原诊断（active，部分替代 ADR-0346）
- [ADR-0346](ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md) — 首次发布前如何撤下内部输入并保持当前配置诊断、有效绑定与 Iceberg 完整声明检查（active，保留退役与直接读取规则，列清单见 ADR-0351，现行声明与绑定见 ADR-0358，刷新分析错误见 ADR-0410）
- [ADR-0344](ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md) — Iceberg 统一按原名寻址，区分分页发现和删除前完整清单（active，部分替代 ADR-0338）
- [ADR-0343](ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md) — FE 如何脱离通用存储并从湖上恢复 MV（active，开发目录的发布顺序见 ADR-0412）
- [ADR-0321](ADR-0321-use-catalog-commit-conditions-for-iceberg-refs.md) — Iceberg ref 单次发布、expire 逐轮提交条件与丢失 ref 的回收审计（active，取代 ADR-0179 第 6 条的本地表级协调与 ADR-0317 第 2 条的 Iceberg 待迁出项）
- [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md) — Connector 如何在宿主轮次内协作并保持原 I/O 事件、单块扫描及真实退出（active，部分替代 ADR-0159／0248 的协作额度）

领域哲学：SPI 只承载 NovaRocks 产品架构明确支持的可替换 provider 契约，不吸收所有跨 crate API。系统定义契约语义，provider 与 consumer 共同依赖统一 SPI，host 负责选择、装配与生命周期；domain API、consumer port、transport 和实现策略保持各自 owner。稳定性由原子演进、conformance 与真实分布式验证保证，不靠兼容 bridge 或 service locator。

- [ADR-0303](ADR-0303-iceberg-writes-through-rest-catalogs.md) — Iceberg 写入为何只通过 REST 发布，配置与测试如何沿相同目录协议（active，替代 ADR-0077/0196）
- [ADR-0302](ADR-0302-declare-oss-protocol-and-sign-actual-requests.md) — 对象服务协议如何按角色冻结，以及原生 OSS 如何复用逐请求授权（active，部分替代 ADR-0201）
- [ADR-0301](ADR-0301-iceberg-managed-files-own-exclusive-object-keys.md) — 受管文件如何独占物理键并在上传退出后凭 ETag 与摘要恢复归属（active，部分替代 ADR-0228）
- [ADR-0453](ADR-0453-install-aws-storage-identities-per-role.md) — FE 和 BE 如何独立选择并续期 S3 文件访问身份（active，补充 ADR-0292、ADR-0302）
- [ADR-0483](ADR-0483-bind-role-storage-to-exact-object-keys.md) — 目录如何隔离存储身份，列举和范围读取如何保留原始对象键（active）
- [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) — 每个角色如何配置 REST credential 接收端、scope 与本地续期（active，部分替代 ADR-0125/0151/0175/0201）
- [ADR-0298](ADR-0298-iceberg-scans-prune-manifests-from-pinned-summaries.md) — Iceberg 普通扫描如何按固定快照的历史分区摘要跳过数据来源，保留完整删除观察和自然末批覆盖事实（active，逐份读取与记账的次序由 [ADR-0400](ADR-0400-read-iceberg-manifests-in-parallel-per-catalog-generation.md) 部分替代，打开时读完由 [ADR-0406](ADR-0406-discover-iceberg-files-while-splits-are-consumed.md) 部分替代）
- [ADR-0278](ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md) — 按可见元组维护非聚合 MV，冻结精确源窗口并核验实际撤回（active，第 6 条的同句重算由 ADR-0329 替代，跨语句重放等由 ADR-0333 替代）
- [ADR-0271](ADR-0271-iceberg-change-window-facts-and-complete-enumeration.md) — Iceberg 源窗口怎样冻结增量能力、净零依据、负权重与差集体量，并由自然末批证明完整枚举（active，部分替代 ADR-0207 的准备投影词汇与空 Delta 称呼，非聚合选路见 ADR-0278，分区提示预算见 ADR-0380，配对与切分见 ADR-0423，计数和完整消费要求保留）
- [ADR-0268](ADR-0268-iceberg-mv-converges-from-the-original-commit.md) — Iceberg MV 如何以每轮 main CAS 发布、以原派发证据结算未知结果并保留精确清理与管理保护（active；部分替代 ADR-0180 第 4 条；非聚合跨进程接续妥协由 ADR-0278 部分替代）
- [ADR-0267](ADR-0267-mv-publishes-bound-source-and-storage-facts.md) — MV 如何沿原语句捕获结构化源事实、用真实存储映射解释发布并在绑定变化时重建（active；新非聚合解释键与分支存储角色由 ADR-0278 部分替代，刷新分析错误见 ADR-0410）
- [ADR-0264](ADR-0264-iceberg-rewrites-preserve-row-identity.md) — Iceberg OPTIMIZE 保留已分配的行身份，由 manifest list 为重写输出分配新范围，v3 缺 next-row-id 返回明确诊断（active。部分替代 ADR-0171 的重写 lineage 规则和 ADR-0174 的 P7a。原不可变 operation、依赖验证、产物归属和其余 vendor 补丁政策继续有效）
- [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) — Iceberg 写类为何共用紧凑接收与 operation 账本，怎样选择建表位置、冻结追加条件并按精确对象清理（active；部分替代 lake publication ADR-0110、ADR-0171、ADR-0198、Iceberg ADR-0239 与维护 ADR-0243）（建表事务与追加条件由 [ADR-0468](ADR-0468-publish-iceberg-replacements-against-the-original-table.md) 部分替代，保留紧凑接收和精确清理）
- [ADR-0468](ADR-0468-publish-iceberg-replacements-against-the-original-table.md) — Iceberg 建表如何选择事务，已有表替换如何保留原身份并校验在途写入（active，部分替代 ADR-0262）
- [ADR-0471](ADR-0471-bind-historical-reads-and-change-windows-before-write-analysis.md) — 按语句时间绑定历史版本，写入复用查询的变更窗口描述和权限检查（active）
- [ADR-0472](ADR-0472-bind-iceberg-audit-reads-and-validate-each-scan.md) — Iceberg 审计如何区分清单引用与条目，分区过滤怎样逐扫描判断（active）
- [ADR-0482](ADR-0482-sort-buffered-pages-before-writing-iceberg-files.md) — 输入页先后不定时，怎样写出有序文件而不增加文件数（active，部分替代文件布局版 ADR-0473 第 2 条）
- [ADR-0473](ADR-0473-freeze-iceberg-file-layout-and-rewrite-scope.md) — Iceberg 写者如何保持文件内排序，按范围整理时哪些删除条目可以随之撤下（active，部分替代 ADR-0251）（逐页排序由 [ADR-0482](ADR-0482-sort-buffered-pages-before-writing-iceberg-files.md) 替代）
- [ADR-0474](ADR-0474-restore-iceberg-main-and-remove-statistics-by-snapshot.md) — Iceberg 如何切换 main 并按快照移除扩展统计，保留两种回滚入口的权限和结果（active）
- [ADR-0475](ADR-0475-resolve-rest-names-and-publish-native-table-transfers.md) — REST 如何解析多级名称、发布原生改名与登记、区分注销和删除并保留未决请求（active，部分替代 Iceberg ADR-0175、ADR-0176）
- [ADR-0260](ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md) — Iceberg 元数据 DELETE 如何在原读观察证明完全吸收，并按当轮最新文件与获胜快照解释原字段和计数（active；部分替代 ADR-0251）
- [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) — Iceberg OPTIMIZE 与主分支 TRUNCATE 为何按各自协议在当轮基准验证，如何原子保护输出规范、保留统计来源并由 Provider 撰写提交失败（active；一般过滤删除由 ADR-0260 细化，TRUNCATE 和重试规则保留）
- [ADR-0284](ADR-0284-freeze-ordinary-byte-values-as-views.md) — Iceberg 普通扫描为何交付规范 view，以及物理维护与写入如何保持原格式权威（active，部分替代 ADR-0247/0248）
- [ADR-0248](ADR-0248-parquet-reader-sizing-and-scan-output-policy.md) — Iceberg 如何按准确语句冻结 Parquet reader 设置，最终输出和来源保管为何归实际 producer 与持有方（active，部分替代 ADR-0014 及会话属性 ADR-0222，扫描上方表示投影由 ADR-0284 替代，Driver 调度协作见 [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)）
- [ADR-0247](ADR-0247-footer-derived-parquet-reader-representation.md) — FS 如何从验证后的 footer 导出解码表示，并隔离解释缓存、原表字段身份及 reader 局部范围（active，部分替代 ADR-0213，开发布局选择与默认 offsets 由 ADR-0284 替代）。ADR-0336 替代共享缓存条款，保留扫描内解释和表示要求。
- [ADR-0336](ADR-0336-worker-file-cache-budget-and-ownership.md) — Worker 如何单独预留文件缓存预算，按服务分配精确范围，并区分索引逐出与读者释放（active，共享范围与预算由 ADR-0460 替代，保留扫描内解释边界）。
- [ADR-0461](ADR-0461-preserve-iceberg-logical-types-and-retained-field-identity.md) — Iceberg 文件如何保留 UUID 和 VARIANT 逻辑类型，字段演进如何保护历史数据的归属（active，部分替代 ADR-0178、ADR-0246）
- [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) — Iceberg ADD FILES 为何共用读取绑定，如何按准确 main 核对候选并保管登记条目（active；部分替代 ADR-0024、lake-publication ADR-0110、ADR-0171 及 Iceberg ADR-0239 的 ADD FILES 条款；无 field ID 文件登记由 ADR-0303 退役） 部分规则由 ADR-0461 替代。
- [ADR-0244](ADR-0244-iceberg-row-dml-conflict-validation.md) — 普通 Iceberg 行级 DML 为何共享准入观察，按隔离级别核对每轮连续快照窗口，并保留 Catalog 三态结果（active，部分替代 ADR-0171 与 ADR-0239 的行级冲突政策；按 [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) 由 Provider 撰写提交失败消息，行级窗口、对外错误形状与原 Catalog 结论保留）
- [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) — Iceberg 元数据维护为何由原语句和准确表对象授权，如何保留 Trino 结果形状、完整有效文件集合与已确认删除事实（active；部分替代 ADR-0110/0198 的显式扫描和自有 ref 条款，以及 ADR-0111/0114/0232 的首次观察状态。内建无表锚 CTAS 扫描由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）
- [ADR-0239](ADR-0239-iceberg-compact-receiving-and-rolling-manifests.md) — Iceberg 为何在同一窗口内紧凑接收，由 operation 在发布期顺序滚动写出新增 manifest，并按条目核对覆盖（active。部分替代 ADR-0171 的紧凑新增文件表示与 ADR-0234 的紧凑新增 manifest 沿用和覆盖，完整接收屏障与原物理对象责任继续有效；登记来源的覆盖由 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 承接。整份保留由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）
- [ADR-0235](ADR-0235-iceberg-write-layout-and-data-plane-capacity.md) — Iceberg 写入为何由 Provider 签发分区亲和、Execution 扩散热点，并以冻结文件政策和真实容量作者承接数据面（active。部分替代 ADR-0023/0030/0133 的固定片段与写集额度。单 root、原提交/清理所有权与根结果分帧保留）
- [ADR-0234](ADR-0234-operation-owned-artifacts-and-bounded-publication-facts.md) — Iceberg 产物为何由同一 operation 保管到终态、按依据复用，以构造时覆盖断言决定发布引用，并让证据和回执只承载有界事实（active；部分替代 ADR-0171 的产物类别、每轮清理、完整账本证据与对象数预算；ADR-0179 的 journal 结论与 ADR-0198 的原责任/退出不变；代码接线已完成，定向验证与最终验收范围另核。紧凑新增 manifest 的沿用及覆盖由 [ADR-0239](ADR-0239-iceberg-compact-receiving-and-rolling-manifests.md) 部分替代，物理账本、退休、原结论与终态清理保留）
- [ADR-0232](ADR-0232-statement-owned-maintenance-statistics-and-state-surfaces.md) — 维护与统计为何归原语句执行，取消为何保留原 Source 至真实退出，状态为何分别由统计、MV 系统关系与管理 API 提供（active；部分替代 ADR-0169/0111/0226，GC Accelerator 由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，Catalog 准入与三态 publication 保留，上游列读取条件与 NULL 规则见 ADR-0428）
- [ADR-0233](ADR-0233-iceberg-mor-only-and-provider-owned-write-validation.md) — Iceberg UPDATE/MERGE 为何统一 MOR、表属性为何不选算法、完整 V/W/T、可达字节与赋值 NULL 为何由原写入作者验证（active；替代 ADR-0063，部分替代 ADR-0049/0055/0191/0221 的 COW 接缝，其余 Provider、折叠与共享 codec 规则保留） ADR-0453 扩展 V2 写入，保留 MOR 与类型校验。
- [ADR-0228](ADR-0228-iceberg-position-delete-materialization.md) — Iceberg v3 位置贡献如何按文件归并、由 BE 物化唯一效果，以及实际上传退出如何取证（active，条件创建与标记规则由 ADR-0301 部分替代）
- [ADR-0227](ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md) — 元数据列举与任务传输为何使用真实容量边界，组批为何只作目标，回复布局如何独立于组批（active，组批目标和排队报价由 ADR-0350 部分替代，保留真实方法边界和解码保护；部分替代 Task创建版0158、0170、0196、HMS版0216与0224的准确固定额度条款，其余规则保留，FE 控制回复的预报价由 ADR-0328 部分替代，普通布局保留）（ADR-0335 部分替代，保留完整列举与方法尺寸）（assignment 字节门由 ADR-0347 取消，方法上限保留）（缓冲容量规则见 ADR-0365）
- [ADR-0225](ADR-0225-iceberg-manifest-source-binding-and-incremental-commits.md) — Iceberg 提交为何在观察时绑定来源、按源过滤并执行标准合并，以及历史输出编码与真实 list 的职责（active）
- [ADR-0224](ADR-0224-mv-document-capacity-comes-from-real-boundaries.md) — MV 文档为何不自设容量额度、读方为何覆盖写方、REST 为何按期望值核验并把 413 归为确定拒绝（active；部分替代 ADR-0180 的额度与首条重评条件，以及 REST 会话版 ADR-0175 的属性保留量与拒绝集；原存放、身份、生命周期、认证与路由保留；薄清单条目/名字/token固定界由 ADR-0227 部分替代，其余文档边界保留，旧 P 的 u16 来源数例证由 ADR-0326 替代）
- [ADR-0219](ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md) — Iceberg lineage 为何只认格式版本、MV为何观察所选快照范围、重复匹配为何按物理行与子句判重并由规划声明Trino错误（active；部分替代ADR-0055的属性准入历史，Provider策略与SQL谓词所有权保留） ADR-0430 保留写入与重复匹配规则，MV 维护按算法检查行谱系。 ADR-0453 替代写入版本和旧文件序列号规则，保留判重。 ADR-0458 将动作码改为子句序号。
- [ADR-0487](ADR-0487-read-iceberg-hms-pointers-under-the-original-request.md) — Iceberg 如何经共享 HMS 客户端判型并沿原请求打开元数据（active）
- [ADR-0216](ADR-0216-hms-uses-upstream-catalog-with-read-fallbacks.md) — HMS 读取的历史限制（由 ADR-0487 替代）
- [ADR-0214](ADR-0214-iceberg-schema-depth-by-decoder-owner.md) — Iceberg schema 为何按解码作者区分逻辑深度、文法物理深度与 SDK manifest 能力边界，并在 DDL 发布前和实际 manifest 解码前准确拒绝（active；部分替代 ADR-0213 的经验深度推导，运行验证状态独立核对）
- [ADR-0213](ADR-0213-iceberg-read-interpretation-and-current-write-authority.md) — Iceberg 读取为何先选 Parquet 解释政策、分开原始与解释缓存，并把历史只读事实与当前写权限分离（active，经验物理深度推导由 ADR-0214 部分替代，supplied schema 边界由 ADR-0247 部分替代，缓存隔离与 Current/Historical 权威保留）。ADR-0336 替代共享缓存条款，保留扫描内解释和表示要求。
- [ADR-0204](ADR-0204-upstream-iceberg-backports-and-provider-suspension.md) — Iceberg 为何仅允许有界的原样上游依赖移植，实验性 Provider 为何保留注册并明确暂停能力（active；ORC 来源与恢复前提由 ADR-0445 替代，Paimon 来源和正式版前提由 ADR-0483 替代，部分替代 ADR-0138/0139/0170/0174，授权读取、唯一 manifest、禁止计量 fork 与同源基线责任保留）
- [ADR-0207](ADR-0207-single-prepared-change-window-and-frozen-source-endpoints.md) — 增量刷新为何每 attempt 只准备一次 typed 窗口、允许源越过冻结 To，并在执行期重新观察对象与端点（active。准备投影与空 Delta 词汇由 ADR-0271 部分替代。混合窗口错误顺序与已准备 Delta 的重复发现由 ADR-0423 替代。单次准备、冻结端点及真实执行观察继续有效）
- [ADR-0198](ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) — 各分布式意图为何共用逻辑执行 owner，分离计算就绪、累计效果、publication 与真实收敛，并复用唯一实际资源预算和可取消背压（active，自动恢复与轮次切换由 ADR-0329 部分替代；部分替代 lake publication ADR-0110、后端自注册 ADR-0111、ADR-0133/0161/0171；不承诺永久阻塞隔离；架构已实施，验证范围、失败处置与验收资格独立核对；FE 发起的 BE attempt 的决定 owner 由 ADR-0230 部分替代；异步逻辑 actor 与分散授权的妥协由 ADR-0237 部分替代；显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，原 publication 与实际退出规则保留。无表锚 CTAS 扫描由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）（ADR-0335 部分替代，保留单一执行作者与发布职责）（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，失败结算不再等待已分离工作，保留就绪与累计效果）
- [ADR-0192](ADR-0192-provider-work-units-share-one-runtime-split-path.md) — Provider 工作单元为何统一走 runtime split，单例提示为何只影响放置，分布聚合与恢复为何各守原 owner（active）
- [ADR-0182](ADR-0182-iceberg-recursive-nominal-field-identities.md) — Iceberg 递归名义领域为何由 Provider 按稳定 field ID 持久声明，并在当前、历史与所选 schema 上严格验证（active，私有 LARGEINT 声明见 ADR-0346，稳定 ID 与历史校验保留，当前声明范围见 ADR-0358）
- [ADR-0179](ADR-0179-iceberg-publication-lifecycle-and-evidence.md) — Iceberg 发布为何由冻结请求、唯一 journal 与独立证据期限拥有，正面核查为何只追加准确归属与收尾事实（active；部分替代 ADR-0118/0171 的 Transaction 与 late carrier、ADR-0175 的会话/生命周期、ADR-0174 的 P2/U4 退出路由；保留认证/路由及 IRU-6b/6c 边界；永久依赖图守卫由 ADR-0190 部分替代，本地表级协调由 ADR-0321 退役，回收期限和文件保护由 ADR-0408 更新，其余发布生命周期裁决保留）
- [ADR-0178](ADR-0178-iceberg-write-type-boundary-and-variant-layering.md) — Iceberg 写出为何冻结完整存储 schema、在 Provider 适配执行载体，并按逻辑类型判定 Variant（active；部分替代 ADR-0174 的 U8/Variant 读取暂缓条款与 ADR-0055 的 Variant 写入载体分歧；其余来源、退出与策略所有权保留） 部分规则由 ADR-0461 替代。

- ADR-0006 — 可替换 provider 契约为何统一进入一个系统 SPI，而普通跨 crate port 不进入（active；其中「Connector 与 StateStore 共用同一个物理 SPI package」这一条前提已由 ADR-0140 替换，其余原则仍有效）
- [ADR-0014](ADR-0014-connector-neutral-file-foundation.md) — 共享文件访问与 Parquet/ORC 物理解码为何属于无 Connector identity 的独立基础（active，批预算归属由 ADR-0248 部分替代）
- ADR-0015 — table-format Connector 为何拥有 read correctness，fragment 只绑定已安装真实 instance（active）
- ADR-0164 — Iceberg 删除成员为何由 FE 冻结闭包、BE 以 task-local union 执行，并分离逻辑集合、加载视图与完整端点（active）（等值加载由 ADR-0347 更新，FE 闭包与端点语义保留）
- ADR-0016 — Connector 为何共享逻辑 identity、但不共享 FE control 与 BE execution runtime（active）
- ADR-0017 — Connector catalog mutation 为何使用 FE-only lease 与三态 external outcome（active）
- ADR-0018 — 静态 Connector predicate 为何以 Exact/PruningOnly/Unsupported 协商、而不扩展 RPC wire（active，Iceberg 文件预选由 ADR-0348 部分替代）
- [ADR-0133](ADR-0133-dataflow-connector-writer-and-frontend-commit.md) — 分布式 writer 为何是普通执行算子、产物走数据流、且只有 FE 能提交（active；全参与者成功门及缺失输出的清理假设由 ADR-0198 部分替代。固定片段与写集额度由 ADR-0235 部分替代。dataflow writer、单 root 的实际资源窗口、每 driver 保管与 FE 提交保留）
- [ADR-0024](ADR-0024-connector-data-mutation-contract.md) — 无需 BE staging 的 data mutation 为何使用 FE-only frozen plan 与 marker-only reconcile（active；ADD FILES 冻结清单和准入规则由 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 部分替代；由 [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) 部分替代 main TRUNCATE 固定基准与禁止换基准重试的条款，无 BE staging 与原结论边界保留）（部分由 ADR-0380 更新）
- ADR-0028 — metadata maintenance 为何由 FE 以 exact lease、durable plan 与 marker reconcile 执行（active；持久计划、恢复、私有产物与回收条款由 ADR-0177 部分替代，FE-only capability、准确 generation 与原子 marker 保留）
- [ADR-0177](ADR-0177-attempt-local-maintenance-inputs-and-single-rewrite-plan.md) — 维护输入为何只驻留当前尝试，且重写读取、writer 与提交为何共用同一份冻结计划（active；部分替代 ADR-0028；由 [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) 部分替代 OPTIMIZE 的会话开启 ref 核对、固定头提交政策及退役的 DV 读载体，单一冻结选择与进程内生命周期保留）
- ADR-0128 — Lifecycle canonical engine is private behind typed digest APIs（active）
- ADR-0127 — participant attempt identity 如何围栏 immutable Stage admission（active）
- [ADR-0130](ADR-0130-connector-role-binding-generation-ownership.md) — 为什么每个进程角色只发布完整的一代绑定（active，开发 CREATE 见 ADR-0412）
- [ADR-0309](ADR-0309-scope-native-execution-formats-to-the-release.md) — 同发布执行格式、Provider 装配和跨发布持久格式各自的演进责任（active；部分替代 ADR-0137、ADR-0139、ADR-0295）
- ADR-0139 — Server 为何以唯一封闭 manifest 定义 active provider 并拒绝退役配置（active；manifest 成员与可用能力的等同由 ADR-0204 部分替代，唯一装配和退役配置拒绝保留）（封闭清单保留，静态 Provider 契约和兼容材料由 ADR-0309 部分替代）
- ADR-0137 — 多 provider 的私有 Connector wire 为何归 provider 自有、RPC 只承载 opaque envelope（active）（私有格式仍归 Provider，人工修订及声明材料由 ADR-0309 部分替代）
- ADR-0138 — Paimon 0.3.0 为何仅为有界授权读取接缝而维护可追溯 vendor patch（active；暂停期间保留 vendor 的裁决由 ADR-0204 部分替代，恢复时的授权读取边界保留）
- ADR-0125 — Backend catalog runtime、Frontend effect owner 与 provider-private proof 为何使用三种不互换 identity（active）
- ADR-0049 — row mutation 的 strategy、identity、route 与 cohort 为何由 Provider 签发并拥有（active）（COW selection/activation route/cohort 由 ADR-0233 部分替代，策略、identity 与剩余 MOR 路由保留）
- ADR-0052 — SHOW CREATE 为何以 exact lease 的有界 table-definition facts 取代 concrete table decode（active）
- ADR-0055 — row-DML 调用方为何只读 Provider 签发的 strategy，而 SQL 谓词合法性为何留在 Core（active；妥协 5 的 forward written-version 预测由 ADR-0171 部分取代，源 facts 与策略归属仍有效）（Variant 写入载体分歧由 ADR-0178 部分替代；lineage 属性历史由 ADR-0219 部分替代；策略与 source facts 所有权保留）（COW 策略与消费者由 ADR-0233 部分替代，其余规则保留）
- ADR-0056 — 摘除 Core 对 provider 的测试依赖时，无法用冻结 SPI facts 表达的断言为何归位到实现旁而非复刻或删除（active）
- ADR-0085 — durable caller 为何通过既有 exact metadata lease capture/rebind 物理表对象，而不依赖统计能力或新增平行 authority（active）
- ADR-0080 — 统计证据为何拆成 collection 级覆盖度与 per-metric 基准版本/来源/数值性质/集合关系四个独立维度（active）（集合关系一维由 ADR-0388 部分替代）
- ADR-0081 — 统计为何是带版本、允许陈旧、由读侧逐 metric 决定可用性的估计事实（active）（回溯上限与集合关系由 ADR-0388 部分替代，允许陈旧和逐列回溯保留）
- ADR-0136 — 统计复用普通聚合、写入数据流和 Provider 单次发布会话，产物展开和 Root 交付部分由 ADR-0372 替代（active）（只与直接父快照合并的规则由 ADR-0388 部分替代）
- ADR-0372 — ANALYZE 与随写统计为何按原清单序号交付，多个目标怎样共享聚合通道（active）
- [ADR-0388](ADR-0388-reuse-each-columns-nearest-ndv-sketch.md) — 行级 DML 之后怎样继续使用旧 NDV，INSERT 与 ANALYZE 怎样按列合并和保留摘要（active，部分替代 ADR-0080、ADR-0081、ADR-0136、ADR-0377）（类型改动后的摘要沿用由 [ADR-0477](ADR-0477-keep-column-statistics-through-schema-changes.md) 部分替代）
- [ADR-0111](ADR-0111-frontend-process-runtime-jobs-and-gc-observation-accelerator.md) — GC first-observation 为何是可重建 Accelerator，且湖上 publication 不允许跨重启作业接管（active；job 保留与取消条款由 ADR-0232 部分替代；GC first-observation 由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，crash-only publication 与表级活动闸门保留）
- ADR-0097 — durable MV 与维护基表 identity 为何保持 opaque、只在 provider-local 边界解释（active）
- [ADR-0389](ADR-0389-judge-parquet-row-groups-and-pages-on-connector-bound-leaves.md) — 列条件用哪个 Parquet 叶的统计判断，行组选择、页索引加载与逐列选页怎样分工（active，部分替代 ADR-0089）
- ADR-0089 — Predicate-driven Parquet page pruning 为何只在 FS reader-open 按实际 physical leaf 计算（active，页选择归 FS、页号不进入载荷与线路仍有效，叶的归属与显式选页由 ADR-0389 替代）
- [ADR-0110](ADR-0110-lake-publication-crash-only-contract.md) — lake publication 为何采用 crash-only outcome、target OCC 与年龄窗 GC（active；本地期限推导外部效果上界及无条件年龄窗回收由 ADR-0198 部分替代，显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，target OCC、autocommit 与无持久接管规则保留；ADD FILES 候选复核由 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 部分替代。CTAS 私有暂存与无表锚扫描、统一发布期限由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 部分替代）
- [ADR-0294](ADR-0294-iceberg-materialized-views-bind-public-definitions-to-private-storage.md) — Iceberg MV 的公开定义、结果与聚合状态、重置代际及精确删除（active，替代 ADR-0154，第 1–3 条的定义摘要与服务资格由 ADR-0305 部分替代） 公开定义和私有对象归属保留，本地投影由 ADR-0338 部分替代。 ADR-0430 保留对象归属和清理，调整状态参与条件。
- [ADR-0154](ADR-0154-mv-documents-are-the-lake-authority.md) — MV 领域文档与准确发布附着为何是湖上权威（superseded → ADR-0294）
- [ADR-0123](ADR-0123-task-update-watermark-retry-delivery.md) — TaskUpdate 如何按序号水位重放未知结果（active，保留水位与原件重放，Create 的身份幂等见 ADR-0161。专用累计错误时长及其调参依据由 [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md) 替代）
- ADR-0118 — Iceberg catalog 语义为何收敛到一个 provider-private owner，并以 operation-shaped admission 取代能力表（active；SDK transaction/action 准备复用许可由 ADR-0171 部分取代，catalog owner 与 operation admission 仍有效；统一 Transaction 与 late TableCommit carrier 由 ADR-0179 替代；Hadoop 客户端由 ADR-0303 退役）
- [ADR-0171](ADR-0171-commit-operation-model.md) — Iceberg 提交为何由不可变意图、依赖验证、attempt staging 与产物 owner 共同完成（active；部分取代 ADR-0118、ADR-0055，细化 lake publication ADR-0110；文档请求形状由 ADR-0180 部分替代，不可变操作、依赖验证与产物所有权保留；late SDK carrier、transaction outcome 与可复用 rewrite manifest 生命周期由 ADR-0179 部分替代；同步等待及 finalize/cleanup 完成边界、无条件年龄窗延续由 ADR-0198 部分替代，原有 Unknown 保护保留；产物类别、每轮清理、不复用 manifest、完整账本证据与对象数预算由 ADR-0234 部分替代，原意图、依赖、字段、一次派发、路径唯一与实际退出仍有效。第 1 节的紧凑新增文件表示由 [ADR-0239](ADR-0239-iceberg-compact-receiving-and-rolling-manifests.md) 部分替代；ADD FILES 候选依赖由 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 部分替代；由 [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) 部分替代 OPTIMIZE 与 main TRUNCATE 的 RefUnchanged 政策及已退役的 DV 压实提交路径。普通 INSERT 只断言默认分区规范的合同由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 部分替代）
- [ADR-0175](ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md) — Iceberg REST 为何每个 generation 只有一份会话、认证头只由角色本地 owner 写、BE 按冻结路由上下文取得，并把 NovaRocks 发出的每个变更请求归为可归属的证据（active；部分替代 ADR-0151 的取得路径含义与 ADR-0174 的 REST 补丁清单、临时结果收窄和 SDK 认证妥协；「core 中只为 REST 服务的补丁仍在」这一妥协由 ADR-0176 部分替代，会话建立、SDK facade、派发后期限与 FE stage 结果投影由 ADR-0179 替代；请求属性保留量与确定拒绝集由 ADR-0224 部分替代，认证、路由、其余状态码与脱敏规则仍有效）
- [ADR-0463](ADR-0463-bind-iceberg-rest-authorization-to-each-reader.md) — Iceberg REST 如何对原语句的同一输入分别授权并保留创建结果（active）
- [ADR-0471](ADR-0471-bind-iceberg-storage-credentials-to-the-table-access.md) — 同一前缀下不同表和读者如何独立取得与续期文件凭据（active，部分替代 ADR-0145、0151、0292）
- [ADR-0176](ADR-0176-iceberg-rest-request-vocabulary-and-supported-server-floor.md) — Iceberg REST 请求词汇为何归连接器、`add-schema` 为何不带 `last-column-id`（支持下限为 Iceberg Java 1.9 语义），view 替换为何总是新增带操作身份的版本并以 `-1` 选择、语义校验为何在派发之前（active；部分替代 ADR-0174 的 core U2/P8/View API 保留项与 ADR-0175 的 core REST 补丁妥协）
- [ADR-0484](ADR-0484-bind-hive-discovery-to-the-installed-catalog.md) — Hive 如何在同一服务身份下区分公开目录代次、可见名称和语句列类型（active）
- [ADR-0485](ADR-0485-assign-hive-parquet-row-groups-before-projection.md) — Hive 如何按原始文件划分读取范围，在投影前确定行组归属并保留实际行数（active）
- [ADR-0486](ADR-0486-load-hive-partitions-by-original-name.md) — Hive 如何区分原始分区名、候选常量、行值与实际文件位置（active）
- [ADR-0488](ADR-0488-resolve-table-redirection-before-interpreting-metadata-names.md) — 如何按最终目录解释后缀和版本，并保留 SQL 来源与实际目标的身份（active）
- [ADR-0491](ADR-0491-project-hive-partitions-from-the-scan-domain.md) — 投影分区在同一次扫描中按压缩域生成和恢复位置（active）
- [ADR-0492](ADR-0492-select-hive-files-before-emitting-parquet-ranges.md) — Hive 按实际目录筛选文件并逐次交付清单引用（active）
- [ADR-0493](ADR-0493-poll-hive-partition-and-directory-loaders-together.md) — Hive 在同一来源中推进分区和目录（active）
- [ADR-0494](ADR-0494-account-hive-file-descriptors-and-schedule-final-ranges.md) — Hive 按文件描述计缓冲并按最终范围调度（active）
- [ADR-0496](ADR-0496-read-hive-scalars-before-partition-coercion.md) — Hive 先按文件和分区读取标量，再转换到表类型（active）
- [ADR-0497](ADR-0497-bind-hive-row-paths-against-each-parquet-file.md) — Hive 按每个 Parquet 文件绑定 ROW 路径和集合层级（active）
- [ADR-0499](ADR-0499-cache-complete-hive-listings-and-flush-by-scope.md) — Hive 按表和原始目录复用完整文件清单，按过程参数失效（active）
- [ADR-0498](ADR-0498-cache-hive-observations-per-request-and-installation.md) — Hive 按请求和安装实例缓存原始 HMS 观察（active）
- [ADR-0490](ADR-0490-select-hive-partitions-for-each-logical-scan.md) — Hive 在逻辑改写后按扫描选分区，按实际取出的详情执行限额（active）
- [ADR-0489](ADR-0489-authorize-hive-columns-at-the-resolved-table.md) — Hive 如何区分来源表名、目标列和元数据关系的列权限（active）
- [ADR-0482](ADR-0482-separate-hive-metastore-connection-failover-from-read-retries.md) — HMS 首轮怎样按实际地址准入、校验身份和换址，方法重试何时结束（active）
- [ADR-0481](ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md) — 共享 HMS 读取怎样传递目录、初始化身份并区分对象缺失与服务失败（active）
- [ADR-0169](ADR-0169-read-only-hms-and-single-writer-admission.md) — catalog owner 为何在零副作用点统一准入、HMS 永久只读，并保留 publication 分离（active；作业来源、按 catalog 分离完成与 job 取消条款由 ADR-0232 部分替代；Hadoop 单写者条款由 ADR-0303 退役）
- ADR-0140 — Provider 契约与测试机制的隔离原则（active，StateStore 专属 API 与 testkit 由 ADR-0343 退役，守卫由 ADR-0190 部分替代）
- [ADR-0158](ADR-0158-bounded-parquet-range-preparation.md) — Parquet 扫描为何由共享 Range 服务派发，并由单一 B/N 后继窗口维持顺序与责任（active；其「同步 reader 占用扫描线程」的妥协已由 ADR-0159 兑现，ADR-0450 调整预取归属和解码并发，保留共享 Range 服务及推测预算）
- [ADR-0159](ADR-0159-driver-polled-connector-scan-streams.md) — connector scan 为何由 driver 直接 poll page stream、在 scan 分支内扇出，并观察 Driver 管理的退出（active，后台文件读见 ADR-0320，协作判据见 ADR-0313）（缓冲容量规则见 ADR-0365）（退出入口与唤醒，由 ADR-0387 更新）（ADR-0450 仅替代单流扇出和过滤位置，保留 Driver 轮询与退出）
- [ADR-0180](ADR-0180-inline-keyed-documents-and-snapshot-records.md) — 应用文档为何按完整语义内联寻址、槽变更推进 main，且快照记录与生命周期回收分工（active；部分替代 ADR-0154、ADR-0171；裁决 1 的额度与首条重评条件由 ADR-0224 部分替代，MV 槽变更的确定竞争重试由 ADR-0268 部分替代第 4 条，第 6 条及其余内联规则保留）

#### 历史

- ADR-0143 — 存储实例签发的尝试与提交核实（superseded → ADR-0343）
- [ADR-0230](ADR-0230-frontend-attempt-decisions-and-transport-custody.md) — FE 原发送代次与联合准入（superseded → ADR-0335，[ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 替换共用宿主并沿用裁决 3 的接收次序）

- [ADR-0077](ADR-0077-hadoop-catalog-create-uses-storage-conditional-publication.md) — Hadoop catalog 曾以存储条件创建发布空表（superseded → ADR-0303）
- [ADR-0196](ADR-0196-hadoop-test-catalog-complete-version-installation.md) — Hadoop catalog 曾使用完整不替换安装与只读版本发现（superseded → ADR-0303）
- ADR-0063 — Copy-on-Write row mutation 的match与rewrite读源为何由Provider按exact base签发（superseded → ADR-0233）
- ADR-0132 — provider 为何拥有 role-binding factory、而 Server 只组装 role-local resource（superseded → ADR-0139）
- ADR-0129 — vended credential 为何必须在 metadata materialization 前按 attempt 收集（superseded → ADR-0145）
- ADR-0022 — Connector statistics capability 为何保持 FE-only、generation-fenced 且不进入 BE binding（superseded → ADR-0136）
- ADR-0082 — 同一快照上的统计发布为何以覆盖度排序、且冲突重试必须重新判定（superseded → ADR-0136）

- ADR-0048 — distributed write为何以 Provider-signed preparation、exact lease 与中立 durable terminal fact 收敛 caller authority（superseded → ADR-0051）
- ADR-0023 — distributed writer 为何以 operation/cohort/execution/writer 分层，并由 FE 聚合外部提交（superseded → ADR-0133。固定 16,384 writer 与 64 MiB 聚合额度由 ADR-0235 取代）
- ADR-0030 — distributed rewrite 为何以 frozen groups、C1 cohorts 与 FE aggregate commit 实现单 snapshot（superseded → ADR-0133。继承的固定 16,384 writer 与 64 MiB 聚合额度由 ADR-0235 取代）
- ADR-0051 — distributed write 为何在 preparation 与 planning 之间强制 exact-generation Provider activation（superseded → ADR-0133）
- ADR-0062 — Copy-on-Write row mutation 的读源为何由 Provider 按 cohort 冻结并以中立 recipe 签发（superseded → ADR-0063）
- ADR-0060 — MV refresh base pin 为何必须从同一 exact metadata 投影 UUID 与 current snapshot（superseded → ADR-0086）
- ADR-0047 — catalog/read admission 为何以 exact Connector generation 与中立 native carrier 封存（superseded → ADR-0103）
- ADR-0103 — 中央 Provider wire authority 与同构 Native build admission 为何统一由 Protocol 和 Frontend topology 拥有（superseded → ADR-0105）
- ADR-0068 — 分布式 DML 的 external write fence 为何做成 catalog 原子条件更新里的线性化点（superseded → ADR-0110）
- ADR-0070 — CTAS takeover 为何使用 catalog-native absent-target fence，并对未广告能力的 catalog 提前拒绝（superseded → ADR-0110）
- ADR-0084 — durable statistics job target binding（superseded → ADR-0111）
- ADR-0061 — MV repartition 为何由 Provider 在单次原子 write commit 中同时切换 partition spec 与 snapshot（superseded → ADR-0112）
- ADR-0112 — MV 运行态为何只属于当前进程、StateStore 为何只保留 lake-source Accelerator（superseded → ADR-0154）
- ADR-0114 — Connector read 为何改用 Trino 对齐的 typed handle/split/page-source 与运行时 split 投递（superseded → ADR-0119）
- ADR-0119 — Connector read 内部 runtime SPI 与 wire codec 为何分离（superseded → ADR-0123）
- ADR-0106 — Native wire 分层、terminal content identity 与 Backend RF correctness owner（superseded → ADR-0113）
- ADR-0104 — Connector execution binding 为何使用 SPI domain declaration、sealed Host 与可重放失败状态机（superseded → ADR-0120）
- ADR-0120 — Frontend restart 后为何仅由 Backend 回收无 query lease 的旧 connector generation（superseded → ADR-0125）
- ADR-0113 — Native wire 为何删除消息自证 digest、只保留跨消息引用与格式边界 fence（superseded → ADR-0126）
- ADR-0126 — Terminal delivery 为何以 participant attempt identity 而非 payload content identity 定位（superseded → ADR-0127）
- ADR-0127 — participant attempt identity 如何围栏 immutable Stage admission（superseded → ADR-0128）
- ADR-0131 — Server 为何从 role-local resource 组装 provider binding（superseded → ADR-0132）
### distributed-query-lifecycle

- [ADR-0446](ADR-0446-apply-current-worker-memory-at-statement-admission.md) — 资源组何时按语句余额阻塞新启动，授予与运行名额如何分别观察（active，部分替代 ADR-0422 的内存及导出限制）
- [ADR-0427](ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md) — 资源组怎样按原申请计入 CPU 和物理扫描用量，在空闲时恢复资格并主动授予（active，部分替代 ADR-0422 的授予条件）
- [ADR-0422](ADR-0422-admit-statements-through-hierarchical-resource-groups.md) — 语句如何在叶组只排一次队，按各级资格授予并沿原路径归还（active，部分替代 ADR-0335 的单一全局组限定，配额与有效并发见 ADR-0427），内存与导出见 ADR-0446
- [ADR-0410](ADR-0410-select-statement-groups-before-applying-session-overrides.md) — 原提交、准备后的类别与本句属性分别在何时决定选组和入队（active）
- [ADR-0429](ADR-0429-freeze-static-plans-before-placing-tasks.md) — 放置前冻结共享计划，按实际实例分配核对发送大小（active，部分替代 ADR-0144 第 3 条）
- [ADR-0417](ADR-0417-separate-coordination-from-statements-and-worker-execution.md) — 一次执行的登记、交付和退出如何衔接原语句与节点（active，部分替代 ADR-0144）
- [ADR-0406](ADR-0406-settle-http-results-on-the-original-statement-and-drive-commands-independently.md) — HTTP 取页、原语句首因与命令退出怎样衔接，清理何时交接或保管（active，部分替代写者 ADR-0370 裁决 1 的激活计算位置）
- [ADR-0412](ADR-0412-publish-development-catalogs-after-materialization.md) — 开发目录何时公开，删除和重建如何影响正在绑定与已绑定的读者（active，部分替代 ADR-0343 第 2 条与 ADR-0130 的首次装载回执）
- [ADR-0401](ADR-0401-collect-final-statistics-in-one-job-per-execution.md) — 查询停止后谁去各台 Worker 取最终统计，取不到时结果、EXPLAIN ANALYZE 和资源释放各等多久（active，部分替代 ADR-0312 裁决 2 的诊断期限和 ADR-0350 裁决 6 的诊断窗口与单次读取。查询详情也重试到清理期限，见 [ADR-0471](ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md)）
- [ADR-0480](ADR-0480-order-scans-by-withholding-their-splits.md) — Join 的构建侧未读完时，怎样推迟探测侧而不改变 Task 的安装（active，部分替代 Split 分配版 ADR-0399 第 3 条）
- [ADR-0399](ADR-0399-let-the-execution-writer-own-split-assignment.md) — 谁决定取批、选址和关源，慢源怎样不拖住其他源和取消，作业 panic 后源怎么处理（active，部分替代 ADR-0370 第 4 条的取批循环 panic 处理）
- [ADR-0396](ADR-0396-retry-root-reads-and-succeed-after-delivering-end.md) — Root 读取短暂失败时怎样恢复，查询在哪一刻算成功，关闭节点要不要先等结果读取停下（active，部分替代 ADR-0350 第 5 条的读取封口）
- [ADR-0461](ADR-0461-prefer-stable-workers-for-cacheable-splits.md) — FE 在合格目标内选择稳定的首选 Worker，首选窗口满时如何继续派发（active，部分替代分片选址版 ADR-0390 第 1 条）
- [ADR-0390](ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md) — 扫描的 Split 如何按各 Worker 未取走的权重选址，窗口多大、在哪里检查，为何各目标独立投递与封口（active，部分替代 Split 投递版 ADR-0347 第 6 条）
- [ADR-0389](ADR-0389-derive-upstream-demand-from-edge-closures.md) — FE 如何只凭各条边的关闭记录判断上游是否还被需要，停供后丢弃哪些更新，以及 Task 状态为何不含 FLUSHING（active，沿用 ADR-0379 的发送结清与节点关闭）
- [ADR-0383](ADR-0383-keep-status-subscriptions-on-fixed-connections.md) — 长状态订阅为何固定使用 4 条连接且不限流数，连接窗口和保活时长怎样与它配合（active，部分替代 ADR-0350 第 3、4 条和 ADR-0360 第 2 条）
- [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md) — FE 如何逐项结清发送、按节点选择关闭和判断状态流失联，并向 Split 调度只报告最终结果（active，部分替代 ADR-0123 和单写者 ADR-0370，扩展 ADR-0350 第 7 条的适用范围）
- [ADR-0378](ADR-0378-run-worker-node-executions-with-one-writer.md) — Worker 如何按节点执行裁决请求、处理写者失效和保管 Root（active，承接 ADR-0211 剩余的 BE 职责）
- [ADR-0393](ADR-0393-encode-root-results-on-the-driver-and-decide-reads-in-the-channel.md) — 查询结果由谁编码，段在哪里切开，读取和确认由谁裁决，节点释放时等谁（active，部分替代 ADR-0340、ADR-0365、ADR-0187 和算子退出 ADR-0387）
- [ADR-0387](ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md) — 算子怎样退出，停止时等谁，没有启动的 Runner 归谁（active，部分替代 ADR-0311、ADR-0159、ADR-0209、工作凭证 ADR-0218 和 ADR-0340）（Root 输出没有后台工作，由 ADR-0393 更新）（停止通知由 ADR-0397 删除）
- [ADR-0397](ADR-0397-own-exchange-receive-endpoints-by-node-execution.md) — Exchange 数据到达时谁判断收不收，关闭后谁回答重发，发送端停止为何不通知对端（active，部分替代 ADR-0209、Exchange ADR-0311 和算子退出 ADR-0387）
- [ADR-0373](ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md) — Worker 为 Task 续接和重放保留哪些控制记录，如何区分控制元数据与执行数据（active，仅替代 ADR-0315 的控制记录内存归属）
- [ADR-0369](ADR-0369-authorize-view-bodies-in-their-execution-context.md) — 嵌套视图如何逐层检查受托权限、求表函数参数并在 Iceberg REST 上转让所有者（active，补充 ADR-0362，刷新入口与物化视图限制由 ADR-0398 替代）
- [ADR-0362](ADR-0362-authorize-original-operations-with-role-local-policies.md) — 原语句、元数据和查询控制如何使用可刷新的系统与实例策略（active，部分替代 ADR-0102、0334、0335，保留原取消、认证、登记与结算）
- [ADR-0392](ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md) — 语句何时等待 Worker 上线，每段执行由谁从受理负责到结束，放置中途取消时谁释放材料（active，部分替代 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 的准备归属与停机次序）
- [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) — FE 如何用一个写者按接收次序推进每段执行，并在同一任务中监督失败收尾（active，受理、放置与停机首步见 ADR-0392，部分替代 ADR-0237 第 5 至 9 条的宿主机制及 ADR-0211、工作凭证 ADR-0218、ADR-0230 的 FE 运行时安排，沿用 ADR-0230 裁决 3 的接收次序。关闭记录合并见 [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md)，保留两个核心与独立监督，取批作业 panic 的处理见 [ADR-0399](ADR-0399-let-the-execution-writer-own-split-assignment.md)）（激活的同步计算见 ADR-0406，保留原作业和单写者）
- [ADR-0360](ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md) — 连接池如何独立完成首拨，调用者如何结算各次发送并在失效时按节点接续关闭（active，部分替代 ADR-0355 第 3 条。长订阅不再等待归还的流位，见 [ADR-0383](ADR-0383-keep-status-subscriptions-on-fixed-connections.md)）
- [ADR-0355](ADR-0355-supervise-role-coordination-separately-from-query-execution.md) — 角色如何独立调度成员观察、控制首拨与公告，按原期限收取作业（active，部分替代 ADR-0211，原任务结算和保管继续有效，首拨归属与撤回后的处理见 ADR-0360，FE 逻辑执行迁移复核见 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md)）

领域哲学：FE 每段逻辑执行由一个写者推进。逻辑执行核心决定单次启动、失败与计算结果，attempt 核心决定 Task 和节点协议。BE Worker 拥有本地执行与资源。外层语句/job 拥有累计业务结果，领域/Provider 拥有 publication。计算就绪、提交、诊断和实际收敛分别取证；内部安全交接后可立即推进领域业务。角色之间只通过版本化 wire 交换事实，FE 内共享契约仅含实际使用的身份、消息与中立事实，不携带 runtime 或领域 policy。取消、丢失、过期 ownership 与进程失败不能抹去已发生效果或未退出责任。

资源沿用原 executor、Transport 和结果预算；普通 Full 是可取消背压。完整依赖事实约束来源与责任，不构成另一套工作类别或依赖域配额。计算位置、仍活数据和残留责任分别退出，超时不证明实际退出。公平推进以资源可用、依赖能够返回为条件；共享 worker 全部永久阻塞时，健康请求与结算也可能不可用，不据此承诺故障隔离或新增 worker 最低数。

- [ADR-0347](ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md) — Iceberg 等值索引为何按扫描共享，FE 怎样依据 BE 节点进展交付大型 split（active，部分替代 ADR-0156、0164、0227、0315。第 6 条的窗口与等待由 [ADR-0390](ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md) 部分替代，保留 64 MiB、软阈值与回执单独结算）
- [ADR-0350](ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md) — 如何随首次创建建立参与，按订阅判断失联，分别确认封闭、实际停止和诊断信息（active，部分替代 ADR-0161、0211、0227、0315、0328 的控制发送规则和 0335。第 7 条的默认 60 秒窗口也用于 FE 状态订阅，见 [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md)。长订阅的连接数与保活时长见 [ADR-0383](ADR-0383-keep-status-subscriptions-on-fixed-connections.md)。正常 Release 的 Root 读取条件由 [ADR-0396](ADR-0396-retry-root-reads-and-succeed-after-delivering-end.md) 更新。诊断信息的读取与期限见 [ADR-0401](ADR-0401-collect-final-statistics-in-one-job-per-execution.md)。第 7 条的重放保留期改由请求携带，公开明细单独计时，见 [ADR-0471](ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md)）
- [ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) — 查询级失败域与有界等待，如何结算原语句、移交等待责任、区分本地分离与实际退休并限制角色关闭等待（active，部分替代 ADR-0198、0217、工作凭证 ADR-0218 和 ADR-0237）（算子工作不再保留未决退出，由 ADR-0387 更新）（Root 编码由 ADR-0393 更新）（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新实际作业监督方式，保留首因、限时等待和真实退出）
- [ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md) — 语句如何只排队一次、何时取尽并归还许可，以及实际资源如何独立退出（active，普通分派许可与队列由 ADR-0350 部分替代，保留语句许可结算和资源背压，取代 ADR-0230）（保留排队与结算，首次领取及取消授权见 ADR-0362）（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新准入和结果的观察来源，保留单次授予及结算条件。单一全局组仅适用于默认模式，见 ADR-0422）
- [ADR-0329](ADR-0329-start-each-logical-execution-at-most-once.md) — 每段分布式计算为何只启动一次，如何区分原操作重放、显式重提与 MV 持久核验（active，部分替代 ADR-0161、0198、0237、0278 的 MV 决策及 ADR-0310）
- [ADR-0328](ADR-0328-isolate-frontend-control-sends-and-observation-connections.md) — FE 收尾和观察发送为何退出逐次联合准入，如何隔离订阅与短读，并按参与历史处理本地拒绝（active，长连接数量和票据路径由 ADR-0350 部分替代，保留控制与短观察隔离，部分替代 ADR-0227 规则 6 和 ADR-0230 的 FE 控制预付条款）（ADR-0335 部分替代，保留控制推进和长短连接隔离）
- [ADR-0325](ADR-0325-select-root-formats-by-consumer.md) — 根结果按消费用途选择格式，物理端口逐列核对逻辑类型与结果域（active，部分替代 ADR-0217、ADR-0273）
- [ADR-0460](ADR-0460-select-iceberg-file-caches-per-catalog.md) — Iceberg 目录如何选择本机内存与磁盘缓存，按来源授权并在压力下收缩索引（active，部分替代 ADR-0336）
- [ADR-0459](ADR-0459-plan-file-cache-pages-before-range-dispatch.md) — 先按原请求合并页缺口，再经现有窗口派发并独立确认回源与交付（active）
- [ADR-0454](ADR-0454-share-immutable-iceberg-metadata-per-role.md) — 角色共享容量，FE 按已授权的不可变文件复用 Iceberg 元数据（active）
- [ADR-0453](ADR-0453-count-physical-input-at-reader-delivery.md) — 读者按新取得的字节计物理输入，共享缓存交付和回源独立观察（active，部分替代 ADR-0416）
- [ADR-0452](ADR-0452-report-statement-progress-and-usage-from-the-original-statement.md) — 系统表、详情、分页和集群首页的语句进展与用量由谁提供，结束、裁剪和迟到报告后怎样保持一致（active，ADR-0466 替代裁决 9 的节点状态部分，补充 ADR-0312、ADR-0416、ADR-0432）
- [ADR-0465](ADR-0465-describe-client-queries-from-facts-fixed-on-the-original-statement.md) — 网页的查询列表和详情由哪些事实组成，何时定稿，`infoUri` 指向哪里（active，部分替代 ADR-0312 裁决 1 的链接部分，补充 ADR-0452）
- [ADR-0466](ADR-0466-read-node-details-on-demand-and-name-process-memory-as-heap.md) — 网页的节点详情由谁读取，没有 JVM 时堆字段填什么，谁能看到节点上的查询（active，部分替代 ADR-0452 裁决 9，补充 ADR-0341、ADR-0432）
- [ADR-0476](ADR-0476-number-public-stages-from-the-root-of-the-plan.md) — 用户看到的阶段号由什么决定，与片段号、内部阶段号怎样对应（active，部分替代 ADR-0471 的首次输出编号，补充 ADR-0456）
- [ADR-0471](ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md) — 网页的执行图和 Task 明细由谁保管、怎样编号，公开明细与内部统计各保留多久（active，部分替代 ADR-0350 第 7 条的保留期和 ADR-0401 裁决 3 的单次重试，补充 ADR-0456、ADR-0465，首次输出执行的阶段号见 [ADR-0476](ADR-0476-number-public-stages-from-the-root-of-the-plan.md)）
- [ADR-0416](ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md) — 运行、逻辑终态与停止如何共同计入原语句的线程 CPU 和物理输入（active，ADR-0453 调整物理输入来源，保留 CPU、Task 归集和原语句补差）
- [ADR-0308](ADR-0308-statement-execution-statistics-follow-original-task-work.md) — 语句统计如何消费实际 Task 运行与收敛，原结算如何决定成功与错误终页的交付时序（active，部分替代 ADR-0203、ADR-0217）（ADR-0335 部分替代，保留原执行统计和终页呈现）
- [ADR-0237](ADR-0237-pure-logical-execution-and-original-host-custody.md) — 逻辑执行与 attempt 为何由两个纯核心决定，如何区分结果交付和实际退出（active，[ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 替代裁决 5 至 9 的 FE 宿主机制，保留纯决定和交付责任。替换轮次的决定和宿主职责由 ADR-0329 部分替代；部分替代 ADR-0198 的异步逻辑 actor 妥协及 ADR-0230 的桥，其余业务、协议与原传输规则保留）（ADR-0335 部分替代，保留纯决定与原宿主职责）（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，允许移交 FE 本地清理，保留纯决定与原工作凭证）
- [ADR-0227](ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md) — 元数据列举与任务传输为何使用真实容量边界，组批为何只作目标，回复布局如何独立于组批（active，组批目标和排队报价由 ADR-0350 部分替代，保留真实方法边界和解码保护；部分替代 Task创建版0158、0170、0196、HMS版0216与0224的准确固定额度条款，其余规则保留，FE 控制回复的预报价由 ADR-0328 部分替代，普通布局保留）（ADR-0335 部分替代，保留完整列举与方法尺寸）（assignment 字节门由 ADR-0347 取消，方法上限保留）（缓冲容量规则见 ADR-0365）
- [ADR-0222](ADR-0222-typed-task-summaries-and-per-kind-completion.md) — summary 为何按封闭种类声明准确作者、先冻结贡献单位、逐种类公平归并并独立核对 Root 与 Task 完成（active；补充 ADR-0206/0208，原发布、严格消费与真实退出保留；生产节点作者一项由 ADR-0278 部分替代）
- [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) — 语句准入、终页交付和实际作业各由谁收尾，如何在同一期限内排空（active）
- [ADR-0217](ADR-0217-sole-trino-entry-and-application-owned-completion.md) — 客户端为何只保留 Trino，命令形状、领域计数与协议投影为何各有原作者，计数数据页为何仍须终页确认（active；部分替代 ADR-0102/0172/0095/0203，原授权、查询期限、typed 事实与实际退出保留，Scalar 输出由 ADR-0325 退役）（ADR-0335 部分替代，保留命令计数和效果）。ADR-0334 部分替代，唯一 Trino 协议和完成投影保留（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，规则 6 的语句等待有界，保留完成投影与页重放）
- [ADR-0203](ADR-0203-client-result-presentation-and-trino-paged-delivery.md) — 客户端结果为何由 FE 冻结呈现族、BE 根任务编码，并以页确认决定 Trino 送达、重放与唯一结算；会话值、变化与查询身份归原应用 owner（active；实现与验证状态独立核对；双族过渡与完成投影由 ADR-0217 部分替代，原查询期限与实际退出规则保留）（ADR-0335 部分替代，保留呈现与重放）。ADR-0334 部分替代，页确认和结算保留。（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新终页交付责任，保留页身份和重放）
- [ADR-0206](ADR-0206-frozen-write-placement-and-task-completion-assembly.md) — change-stream 写入为何从同一冻结图独立绑定放置、实际 driver、准确 summary 来源和 strict 成功尾部，再交原 FE publication（active；补充 ADR-0208 与 ADR-0198，不替代 Provider 或发布 owner）
- [ADR-0198](ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) — 各分布式意图为何共用逻辑执行 owner，分离计算就绪、累计效果、publication 与真实收敛，并复用唯一实际资源预算和可取消背压（active，自动恢复与轮次切换由 ADR-0329 部分替代；部分替代 lake publication ADR-0110、后端自注册 ADR-0111、ADR-0133/0161/0171；不承诺永久阻塞隔离；架构已实施，验证范围、失败处置与验收资格独立核对；FE 发起的 BE attempt 的决定 owner 由 ADR-0230 部分替代；异步逻辑 actor 与分散授权的妥协由 ADR-0237 部分替代；显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，原 publication 与实际退出规则保留。无表锚 CTAS 扫描由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）（ADR-0335 部分替代，保留单一执行作者与发布职责）（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，失败结算不再等待已分离工作，保留就绪与累计效果）
- [ADR-0191](ADR-0191-frozen-fold-facts-and-shared-compiled-evaluation.md) — 折叠为何保留真实 binding、共享转换与 typed 失败，兼容材料为何只保留真实 owner（active；COW 专属声明、物化与赋值接缝由 ADR-0233 部分替代；专用折叠请求、FE 投影与单节点入口由 ADR-0242 部分替代）
- [ADR-0193](ADR-0193-task-conclusion-proposals-and-settled-points.md) — Task 如何交接提议并由唯一写者裁决（active，部分替代 ADR-0187。单一结论、原始失败与封存前的细化仍有效，原结算屏障和因果交接见 ADR-0378）
- [ADR-0187](ADR-0187-receiver-owned-steps-and-single-task-conclusion.md) — 接收方为何接受后准备、领域失败为何贯穿唯一 Task 结论，并由原 owner 继续观察真实退出（active；仅部分替代 ADR-0095 对已知非 Analyze 执行事实的不透明化，Analyze code/span 与历史 MV 边界保留；规则 5 的隐含同步收据由 ADR-0193 部分替代，单一接受事务、细化及其余规则保留，Driver 调度协作见 [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)）（Root 输入许可由 ADR-0393 撤下）
- [ADR-0185](ADR-0185-compiled-packages-are-the-sole-static-plan-path.md) — 静态计划为何只走 compiled package，能力缺口为何以准确拒绝与完整失败账交接，最终为何仍须全量清账（active；部署兼容材料由 ADR-0295 部分替代，compiled package 路径与自报保留）
- ADR-0007 — FE 全局协调与 BE 本地查询生命周期为何保持进程和状态机分离（active）
- ADR-0011 — 请求执行为何使用 immutable context、一次 topology capture 并拒绝 ambient fallback（active）
- ADR-0012 — Query session admission 与 router 为何由 frontend 拥有、core 只保留 wire/compiler kernel（active）
- [ADR-0102](ADR-0102-mysql-kill-connection-lifecycle-ownership.md) — MySQL KILL 为何经 exact generation token 与 protocol-owned connection lifecycle 实现（active；连接载体与 KILL surface 由 ADR-0217 部分替代，授权与实际退出边界保留）（仍按原查询取消，主体判断见 ADR-0362）
- [ADR-0172](ADR-0172-mysql-query-deadlines-and-active-delivery-work-budgets.md) — MySQL 查询期限、累计30秒活跃交付工作与绝对5秒Closing为何由不同owner约束（active；MySQL 载体部分由 ADR-0217 替代，原查询期限、typed 原因与实际退出规则保留）
- ADR-0128 — Lifecycle canonical engine is private behind typed digest APIs（active）
- ADR-0092 — 查询 execution identity 为何以 process-local namespace 与连续 sequence 保持既有 wire 形状（active）
- [ADR-0123](ADR-0123-task-update-watermark-retry-delivery.md) — TaskUpdate 如何按序号水位重放未知结果（active，保留水位与原件重放，Create 的身份幂等见 ADR-0161。专用累计错误时长及其调参依据由 [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md) 替代）
- [ADR-0124](ADR-0124-native-compatibility-islands-and-ingress-admission.md) — Native 入口如何依靠准确角色、参与和路由身份（active；部署准入和就绪由 ADR-0295 部分替代，独立 Exchange 路由核对保留）
- [ADR-0201](ADR-0201-role-local-node-credential-sources.md) — 节点身份为何使用独立 NodeLocal 来源、各角色本地取得并复用原 authority 续期，而不冒充 Static 或 Vended（active；部分替代 ADR-0151 的 NodeLocal principal 含义，S3-only OSS I/O 由 ADR-0302 部分替代）
- ADR-0151 — 凭据续期为何由用它签名的那个消费者驱动、材料为何不再跨进程（active；supersedes ADR-0149；取得路径的含义由 ADR-0175 部分替代：两条路径都携带 FE 冻结的公开路由上下文、执行节点不建会话、vended 读取准入要求 BE 首次取得；消费侧续期与材料不跨进程仍有效）
- [ADR-0175](ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md) — Iceberg REST 为何每个 generation 只有一份会话、认证头只由角色本地 owner 写、BE 按冻结路由上下文取得，并把 NovaRocks 发出的每个变更请求归为可归属的证据（active；部分替代 ADR-0151 的取得路径含义与 ADR-0174 的 REST 补丁清单、临时结果收窄和 SDK 认证妥协；「core 中只为 REST 服务的补丁仍在」这一妥协由 ADR-0176 部分替代，会话建立、SDK facade、派发后期限与 FE stage 结果投影由 ADR-0179 替代；请求属性保留量与确定拒绝集由 ADR-0224 部分替代，认证、路由、其余状态码与脱敏规则仍有效）

- [ADR-0161](ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md) — 纯本地程序为何分离 Task 接管、安装、覆盖观察与实际收敛（active，参与建立和关闭由 ADR-0350 部分替代，保留接管与安装的区别、域顺序和实际退出，第 9 条的换轮许可由 ADR-0329 部分替代，读取封口与逻辑业务结论边界由 ADR-0198 扩为通用计算就绪及独立语句结果，覆盖观察与累计围栏的表示由 [ADR-0315](ADR-0315-resume-task-observation-by-source-revision.md) 部分替代，准确身份、Accepted/Installed、接管与 Quiesce 同序及实际收敛保留）（ADR-0335 部分替代，保留安装、生命周期与边关闭，准备调度与交接由 ADR-0378 替代）
- [ADR-0315](ADR-0315-resume-task-observation-by-source-revision.md) — Task 状态按源修订号续接，按代维护书签，应用前核对回执容量（active，部分替代 ADR-0161，节点进展见 ADR-0347，围栏与成员推断见 ADR-0350，控制记录内存归属由 [ADR-0373](ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md) 替代）

#### 历史

- [ADR-0218](ADR-0218-work-credentials-and-credentialed-entries.md) — 工作凭证与启动入口（由 [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 替代）
- [ADR-0211](ADR-0211-deterministic-control-runtime-and-task-ownership.md) — 共同控制运行时如何保管工作与终态记录（superseded → [ADR-0378](ADR-0378-run-worker-node-executions-with-one-writer.md)，FE 调度见 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md)）
- [ADR-0230](ADR-0230-frontend-attempt-decisions-and-transport-custody.md) — FE 原发送代次与联合准入（superseded → ADR-0335，[ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 替换共用宿主并沿用裁决 3 的接收次序）

- ADR-0146 — 逻辑执行为何拥有 attempts、结果可见性与残余收敛，并在其下保留 Task 唯一生命周期权威（superseded → ADR-0161）
- ADR-0157 — Native RPC 接收保护为何分布在认证后入口、方法尺寸门和 codec（superseded → ADR-0161）
- ADR-0158 — Task 创建为何只冻结一次、按准确 identity 与生命周期重放，逻辑执行为何只激活一次计划；准确文件 ADR-0158-task-creation-is-frozen-once-and-replayed-by-identity.md（superseded → ADR-0161；原固定描述符/单操作固有上限表述另由 ADR-0227 部分替代）

- ADR-0149 — vended 凭据续期失败为何只终结本轮、失效判定为何收归访问解析点（superseded → ADR-0151）
- [ADR-0010](ADR-0010-explicit-query-cancellation-surface.md) — 显式 query cancellation surface 为何以 MySQL KILL QUERY 和 frontend session owner 实现（superseded → ADR-0102）
- ADR-0076 — Runtime Filter terminal observation 为何由 Backend participant 有界聚合、并仅经 typed QLC contribution 出域（superseded → ADR-0078）
- ADR-0047 — catalog/read admission 为何以 exact Connector generation 与中立 native carrier 封存（superseded → ADR-0103）
- ADR-0103 — 中央 Provider wire authority 与同构 Native build admission 为何统一由 Protocol 和 Frontend topology 拥有（superseded → ADR-0105）
- ADR-0078 — Runtime Filter terminal observation 为何只作观测，且以 P0/P1/P2 查询终止契约交付（superseded → ADR-0106）
- ADR-0079 — IDL/proto 为何是 FE/BE 中立 query lifecycle 契约的规范形式、Protocol 如何同时拥有 schema 与已验证值（superseded → ADR-0106）
- ADR-0098 — native DTO 的字段路径与验证错误为何由 Protocol 独占、而不保留 Core family 门面（superseded → ADR-0106）
- ADR-0105 — Provider wire authority 为何与 SPI domain carrier 分离、但仍保持单一 Protocol digest（superseded → ADR-0106）
- ADR-0106 — Native wire 分层、terminal content identity 与 Backend RF correctness owner（superseded → ADR-0113）
- ADR-0113 — Native wire 为何删除消息自证 digest、只保留跨消息引用与格式边界 fence（superseded → ADR-0126）
- ADR-0126 — Terminal delivery 为何以 participant attempt identity 而非 payload content identity 定位（superseded → ADR-0127）
- ADR-0127 — participant attempt identity 如何围栏 immutable Stage admission（superseded → ADR-0128）
- ADR-0008 — 分布式查询为何使用 Init/Stage/Start 三阶段启动（superseded → ADR-0135）
- ADR-0114 — participant 分类为何以载荷为唯一权威表示，删除自证式派生的 participant_roles 字段（superseded → ADR-0135）
- ADR-0135 — 分布式工作为何以 task 为单位创建、驱动与终结，而不是 query-wide participant 状态机（superseded → ADR-0146）

### sql-compiler

- [ADR-0495](ADR-0495-group-shared-distinct-inputs-before-ordinary-aggregation.md) — 多个 DISTINCT 调用如何共享分组键、保留参数位置并重新绑定普通更新（active）
- [ADR-0478](ADR-0478-plan-only-subqueries-whose-results-are-read.md) — 没人读取的子查询是否执行和检查行数，哪些位置算读取（active，部分替代 ADR-0327）
- [ADR-0477](ADR-0477-keep-column-statistics-through-schema-changes.md) — 表结构改动后 ANALYZE 按哪份定义选列，旧摘要怎样继续使用（active，部分替代 ADR-0388）
- [ADR-0479](ADR-0479-wrap-grouped-aggregates-for-distinct-input.md) — 分组聚合的 DISTINCT 由谁去重，新增聚合时怎样表态，包装的调用为何只有单阶段（active）
- [ADR-0475](ADR-0475-merge-ordered-lanes-inside-each-task.md) — 全局有序怎样分摊到各 Worker 和 Task 内的各路，再由谁合成一条有序流（active，部分替代 ADR-0162 的全局排序工作集集中）
- [ADR-0471](ADR-0471-build-either-side-of-preserving-joins.md) — 半连接、反连接和左右外连接可以由哪一侧建表，何时能广播或过滤，一行命中后省去什么（active）
- [ADR-0470](ADR-0470-skip-query-ordering-that-no-reader-observes.md) — 查询里的 ORDER BY 什么时候不用执行，写入源和物化视图刷新的最外层怎样判断（active）
- [ADR-0473](ADR-0473-plan-subqueries-at-their-consuming-relation.md) — 子查询在哪一层计算，成员比较如何区分用途，相关分区怎样保留完整候选（active，部分替代 ADR-0250、ADR-0270、ADR-0327）

- [ADR-0463](ADR-0463-execute-row-patterns-over-ordered-partitions.md) — MATCH_RECOGNIZE 为何是独立的关系节点，条件和度量怎样读取已归类的行（active）
- [ADR-0461](ADR-0461-reuse-strict-winners-for-distinct-extrema-windows.md) — 布尔与极值窗口何时可复用普通折叠及如何保留首个胜者（active）
- [ADR-0459](ADR-0459-limit-lateral-rows-by-window-position.md) — 读左列的 LATERAL 怎样按左行排序取行，LEFT 展开左数组时怎样区分元素和补行（active）
- [ADR-0454](ADR-0454-keep-numeric-aggregate-order-and-result-types.md) — 数值窗口如何按帧判重并保持分组、窗口和物化视图的返回类型与溢出语义（active）
- [ADR-0453](ADR-0453-bind-statistical-arguments-before-window-deduplication.md) — 统计窗口何时转换实参、按整对判重和重建离差（active）
- [ADR-0449](ADR-0449-group-lateral-aggregates-by-a-row-key.md) — 读左列的 LATERAL 聚合为何按左行编号分组，空明细、参数错误和 LEFT 补行怎样处理（active）
- [ADR-0448](ADR-0448-rewrite-lateral-queries-into-joins.md) — 读左列的 LATERAL 为何在构建逻辑计划时改写成连接，左连接的命中和求值范围怎样保住（active）
- [ADR-0454](ADR-0454-validate-statements-at-the-authorized-analysis-boundary.md) — 校验何时完成授权，怎样复用 INSERT 目标声明且不打开写会话（active）
- [ADR-0455](ADR-0455-explain-io-at-the-selected-scan-boundary.md) — IO 如何在分片前报告选定的扫描，如何检查公开名称、列域与累计估算（active）
- [ADR-0476](ADR-0476-number-public-stages-from-the-root-of-the-plan.md) — 用户看到的阶段号由什么决定，与片段号、内部阶段号怎样对应（active，部分替代 ADR-0471 的首次输出编号，补充 ADR-0456）
- [ADR-0456](ADR-0456-map-display-ids-once-per-distributed-plan.md) — 分布式计划如何统一节点编号、保留公开字段并交付 LOGICAL 警告（active）
- [ADR-0442](ADR-0442-share-pivot-inputs-below-the-aggregation.md) — PIVOT 的多个聚合、元组取值和子查询哪些要按取值复制，哪些每行只算一次，分组集合何时展开（active，部分替代 ADR-0441 裁决 2 和 4）
- [ADR-0441](ADR-0441-expand-pivot-into-filtered-aggregates.md) — PIVOT 为何在分析时展开成带 FILTER 的聚合，列名和易变输入怎样处理（active，逐调用复制和共用输入的完整规则见 ADR-0442）
- [ADR-0440](ADR-0440-sample-data-splits-before-assignment.md) — TABLESAMPLE SYSTEM 的一段是什么，为何在分配 Split 之前取舍，哪些关系可以抽样（active）
- [ADR-0439](ADR-0439-sample-rows-with-a-filter-at-the-relation.md) — TABLESAMPLE BERNOULLI 为何就是关系上的易变过滤，比例怎样求值，CTE 的样本由谁共享（active）
- [ADR-0438](ADR-0438-keep-boundary-peers-by-rank-in-topn.md) — FETCH FIRST WITH TIES 为何按 rank 保留候选，哪些 TopN 优化可以沿用、哪些必须停用（active）
- [ADR-0437](ADR-0437-start-empty-groups-in-the-stage-that-reads-rows.md) — 空的分组集合没有输入时由谁产出一行，多个 Task 怎样只留一行（active）
- [ADR-0436](ADR-0436-settle-all-set-operations-on-the-left-rows.md) — INTERSECT ALL 与 EXCEPT ALL 为何保留左侧的行，次数由谁统计、怎样逐行结算（active，部分替代 ADR-0243 对 ALL 的拒绝）
- [ADR-0425](ADR-0425-request-planning-statistics-by-bound-input.md) — 怎样从可能的计划选择追溯表绑定，区分未请求的统计、缺失指标与可展示的估算（active）
- [ADR-0420](ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md) — 行过滤和列掩码在哪一层求值，受影响的物化结果何时能复用（active，部分替代 ADR-0398 裁决 6）
- [ADR-0407](ADR-0407-authorize-materialized-view-refreshes-as-the-caller.md) — 刷新物化视图从谁的权限开始，经过嵌套视图时检查到哪一层（active，部分替代 ADR-0398）
- [ADR-0433](ADR-0433-validate-values-at-input-and-constraint-boundaries.md) — 一批值在哪里必须检查类型和非空要求，在哪里可以直接使用（active，部分替代 ADR-0331 字节布局规则 2）
- [ADR-0430](ADR-0430-count-distinct-values-in-retained-window-frames.md) — 窗口去重计数如何按活跃键次数撤回、处理排除并释放历史（active）
- [ADR-0427](ADR-0427-advance-windows-by-row-and-frame-readiness.md) — 按窗口组预投影，按行及帧就绪推进、按列释放和按页交付（active，部分替代 ADR-0274、窗口帧版 ADR-0401、排序版 ADR-0406 和数值直方图版 ADR-0417）
- [ADR-0406](ADR-0406-share-typed-ordering-and-preserve-window-frames.md) — 排序、窗口和聚合怎样共用类型化顺序，交换后怎样补排，哪些移动帧可以撤回（active，部分替代 ADR-0364 和窗口帧版 ADR-0401，第 6 条的排除更新见 ADR-0427）
- [ADR-0398](ADR-0398-compute-materialized-views-as-their-owners.md) — 物化视图如何授权创建、读取、转让、私有表和改写（active，部分替代 ADR-0362 和 ADR-0369，裁决 1 的刷新身份与裁决 2 由 ADR-0407 替代，裁决 6 的候选资格由 ADR-0420 替代）
- [ADR-0390](ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md) — 深表达式为何不设层数和数量上限，怎样防止栈溢出和重复展开，规划时间怎样限制（active，部分替代 ADR-0153 的表达式节点数与深度限制）
- [ADR-0382](ADR-0382-bind-function-preimages-and-decide-scan-residuals-in-fe.md) — 选中重载如何提供原像，TRY 内何时能改写，FE 如何决定扫描残式（active，部分替代 ADR-0327 的 R1、R3 和读取与变更条款）
- [ADR-0327](ADR-0327-separate-predicate-movement-from-scan-constraints.md) — 谓词移动、求值需求、必要扫描域及 runtime filter 放置（active，普通位置的两类报错例外、读取撤除及物理包变更见 ADR-0382，内连接之间的投影见 ADR-0393）（[ADR-0473](ADR-0473-plan-subqueries-at-their-consuming-relation.md) 部分替代，保留谓词移动与扫描域规则）（没人读取的标量子查询的行数断言由 [ADR-0478](ADR-0478-plan-only-subqueries-whose-results-are-read.md) 部分替代）
- [ADR-0374](ADR-0374-keep-sql-completion-independent-of-estimated-batch-bytes.md) — SQL 补全按请求身份和语义校验，MV 在核验后按身份去重（active，部分替代 ADR-0338 第 4 条）
- [ADR-0369](ADR-0369-authorize-view-bodies-in-their-execution-context.md) — 嵌套视图如何逐层检查受托权限、求表函数参数并在 Iceberg REST 上转让所有者（active，补充 ADR-0362，刷新入口与物化视图限制由 ADR-0398 替代）
- [ADR-0402](ADR-0402-separate-public-hyperloglog-values-from-aggregate-state.md) — 按日保存的 HyperLogLog 怎样跨引擎合并，怎样保留空组和空摘要的区别（active）
- [ADR-0417](ADR-0417-preserve-numeric-histogram-compaction-across-window-frames.md) — 数值直方图怎样逐帧保留压缩结果（active，第 2 条的快照保管期由 ADR-0427 替代）
- [ADR-0403](ADR-0403-preserve-qdigest-input-domains-and-snapshot-time-dependent-window-results.md) — QDigest 怎样保留输入域，带衰减的合并窗口怎样保持布局和输出一致（active）
- [ADR-0418](ADR-0418-preserve-tdigest-merge-inputs-and-batch-interpolation.md) — TDigest 怎样保留外来摘要参数与整行插值行为（active）
- [ADR-0419](ADR-0419-preserve-setdigest-sampling-and-merge-order.md) — SetDigest 如何保留采样与合并顺序（active）
- [ADR-0364](ADR-0364-preserve-grouping-before-pruning-aggregate-order.md) — 删除调用内排序前怎样保留分组行数并独立判定阶段合并（active，部分替代 ADR-0274，规则 3 和移动帧代价由 ADR-0406 更新）
- [ADR-0420](ADR-0420-bind-partition-keys-before-costing-pruned-joins.md) — 连接裁掉原分区键后如何沿用分区并在计价前绑定比较（active）
- [ADR-0370](ADR-0370-report-actual-partitions-and-bind-equivalent-join-keys.md) — 实际分区、输入组等价与有序键约束仍有效，配对时机与内连接输出换键见 ADR-0420（active）
- [ADR-0377](ADR-0377-qualify-broadcast-by-grounded-build-size.md) — 自动广播如何按有据行数与输出列宽判断资格，Join 和 Exchange 怎样分别计入复制与传输代价（active）（裁决 1 对 NDV 的限制由 ADR-0388 放宽）
- [ADR-0385](ADR-0385-estimate-filters-from-their-original-input.md) — 连续过滤怎样分别估算计价和有据行数，如何保留当前 NDV 与日期时间比较单位（active）
- [ADR-0386](ADR-0386-enumerate-connected-join-splits-in-the-memo.md) — 一段内连接有哪些可选顺序，同一组输入取哪个估值，搜索范围由什么限定（active，投影边界、缺行数和根估值由 ADR-0393 部分替代，切分范围见 ADR-0502）
- [ADR-0502](ADR-0502-reorder-directional-matches-with-inner-joins.md) — 半反连接何时能与内连接一起重排，怎样保留匹配方向和错误保护（active，部分替代 ADR-0386 裁决 2）
- [ADR-0393](ADR-0393-reorder-joins-through-projections-in-two-partitions.md) — 视图、派生表和 CTE 里的连接怎样与外面一起重排，计算列在哪里执行（active，部分替代 ADR-0327 的 R3 和 ADR-0386）
- [ADR-0399](ADR-0399-report-planner-estimates-and-rule-costs-in-trino-form.md) — EXPLAIN、查询详情和系统表怎样说明估算、连接顺序与规划耗时，什么时候写 `?`（active）
- [ADR-0388](ADR-0388-reuse-each-columns-nearest-ndv-sketch.md) — 行级 DML 之后怎样继续使用旧 NDV，INSERT 与 ANALYZE 怎样按列合并和保留摘要（active，部分替代 ADR-0080、ADR-0081、ADR-0136、ADR-0377）（类型改动后的摘要沿用由 [ADR-0477](ADR-0477-keep-column-statistics-through-schema-changes.md) 部分替代）
- [ADR-0359](ADR-0359-keep-legacy-json-paths-typed-and-numeric-spellings-separate.md) — 传统 JSON 如何按需读取原文、保留路径类型，并分开数字拼写与计算值（active）
- [ADR-0358](ADR-0358-separate-iceberg-column-declarations-from-distinct-state.md) — Iceberg 窄整数声明、读取绑定与去重状态怎样独立演进（active，部分替代 ADR-0182、ADR-0346、ADR-0249）

- [ADR-0357](ADR-0357-separate-call-arity-scalar-demand-and-relational-probes.md) — 调用宽度、标量选行与子查询探测如何分别决定合法性和错误范围（active，部分替代 ADR-0255 和 ADR-0288）
- [ADR-0348](ADR-0348-analyze-ordinary-arguments-before-reporting-unknown-functions.md) — 普通未知调用如何保留首个实参错误和位置，何时延后分析 lambda（active，部分替代 ADR-0322，补充 ADR-0346）
- [ADR-0401](ADR-0401-evaluate-typed-window-frame-inputs-once.md) — 窗口如何共享逐行边界、同伴与排除后的保留位置（active，规则 4 的连续帧更新由 ADR-0406 扩展，第 4 条的排除更新见 ADR-0427）
- [ADR-0400](ADR-0400-resolve-window-definitions-before-normalizing-calls.md) — 命名窗口如何保留输入列与分组依赖，哪些调用可以改变帧方向（active）
- [ADR-0376](ADR-0376-bind-aggregate-callbacks-by-logical-position.md) — 聚合回调如何按原逻辑位置绑定，在分片、合并与窗口中使用各自的值列（active）
- [ADR-0354](ADR-0354-bind-ordered-lambda-arguments-and-carry-state-between-requests.md) — 高阶调用如何区分严格与可空输入，按原位置绑定回调并逐步交接状态（active，补充 ADR-0272、0349）
- [ADR-0349](ADR-0349-order-collection-inputs-and-map-probes.md) — 高阶集合调用如何按普通实参、键探测和回调的实际顺序保留首错（active，补充 ADR-0272、0281、0347）
- [ADR-0347](ADR-0347-use-typed-collection-keys-and-host-admission.md) — 集合标量如何组合 JSON、VARIANT 键操作并按宿主预算写出并集（active，补充 ADR-0265、0266、0333）
- [ADR-0351](ADR-0351-isolate-iceberg-base-table-failures-in-column-listings.md) — Iceberg 列清单为何整表校验并按表省略，直接查看定义时怎样还原诊断（active，部分替代 ADR-0346）
- [ADR-0346](ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md) — 首次发布前如何撤下内部输入并保持当前配置诊断、有效绑定与 Iceberg 完整声明检查（active，保留退役与直接读取规则，普通未知调用见 ADR-0348，列清单见 ADR-0351，现行声明与绑定见 ADR-0358，刷新分析错误见 ADR-0410）
- [ADR-0333](ADR-0333-bind-nested-operations-and-call-protocols-per-overload.md) — 同名标量和高阶重载如何确定调用协议、嵌套操作与分配宿主（active，细化 ADR-0322）
- [ADR-0356](ADR-0356-freeze-temporal-template-language-and-year-window.md) — 日期模板如何按语句冻结语言和两位年份，按原值取地区名称，并约束跨会话复用（active，细化 ADR-0332）
- [ADR-0332](ADR-0332-bind-hidden-scalars-by-purpose-and-freeze-their-environment.md) — 如何在同一登记中区分普通重载与精确用途，冻结语句环境并处理 DATE 越界（active，细化 ADR-0322，部分替代 ADR-0256）
- [ADR-0330](ADR-0330-commit-nested-scalar-output-at-the-parent-row.md) — 嵌套标量函数如何核对同型复制、按父行撤回子项并保留借用来源（active）
- [ADR-0331](ADR-0331-separate-byte-layout-admission-row-demand-and-materialization.md) — 标量字节值如何按已选布局准入、按严格位置确定需求、按真实输出核对容量与字典复用（active，已绑定实参的逐批复查由 ADR-0432 替代，严格位置规则保留）
- [ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) — 各函数族如何一次登记签名、效应、依赖与实现，按原重载传递身份、诊断及聚合语义（active，受检安装见 ADR-0285，第 5 条中普通未知调用的诊断顺序由 ADR-0348 替代，重载选择、参数上限和排序规则保留）
- [ADR-0289](ADR-0289-scalar-sql-json-path-is-a-checked-call-request.md) — 标量 SQL/JSON 路径如何冻结请求并保持参数顺序、默认守卫和实际保管（active）

- [ADR-0288](ADR-0288-json-relations-use-canonical-keys-and-original-representatives.md) — JSON 关系为何共用规范键，GROUP BY 如何在分布式合并后交付实际输入元组（active，外层条件保护探测的规则由 ADR-0357 部分替代，保留规范键、分组和 FILTER）
- [ADR-0286](ADR-0286-retained-cte-output-breaks-structural-waits.md) — FE 如何在初始有环分量内确定准确的 CTE 留存边（active）

- [ADR-0285](ADR-0285-checked-function-installations-own-execution-admission.md) — 实际受检注册怎样与应装声明对账，并让 FE 准入与 BE 准备使用同一封存（active，承接 ADR-0185 的独立安装证据；部署兼容材料按 ADR-0295；新 builtin 的登记由 [ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) 细化）
- [ADR-0281](ADR-0281-argument-demand-preserves-sql-errors.md) — 位置级实参需求、布尔行域、首行错误、Let 及有序候选怎样贯穿 FE、BE 和关系删行（active，部分替代 ADR-0272 的同一父行尾部提前批处理）
- ADR-0280 — SQL 改写如何共同消费原静态效应和实际求值行域，保护 Join 及 runtime filter 的生效点（superseded → ADR-0327）
- [ADR-0279](ADR-0279-one-logical-type-depth-and-schema-free-constants.md) — 统一逻辑深度、Arrow 编码语法、单记录常量、Iceberg 位置和 MOR 签发身份（本地已验证）
- [ADR-0276](ADR-0276-plan-freezing-uses-frontend-planning-memory.md) — FE 静态片段冻结的规划侧内存归属、可失败整段编码分配和最后字节别名观测（active）
- [ADR-0275](ADR-0275-approximate-distinct-freezes-precision-for-split.md) — 近似去重怎样从原参数取得固定精度，统一 HLL 状态并复核分阶段来源（active，部分替代 ADR-0259 的普通近似去重状态）
- [ADR-0462](ADR-0462-include-retained-order-keys-in-window-distinct.md) — 窗口 DISTINCT 如何按逻辑实参和保留的函数排序键选取代表行（active，部分替代 ADR-0274 第 1 条）
- [ADR-0465](ADR-0465-bind-row-expansion-by-source-and-ordinal.md) — 星号如何按来源绑定，ROW 按字段位置展开并共享一次计算（active）
- [ADR-0274](ADR-0274-window-setup-precedes-tracked-batch-output.md) — 窗口调用怎样核对原重载，在需求前完成必需检查并按实际布局和预算发射（active，第 1 条有序窗口的去重见 ADR-0462，无序窗口聚合的排序处理见 ADR-0364，第 2 条的投影与首发时序见 ADR-0427）

- [ADR-0272](ADR-0272-collection-lambdas-use-bound-body-requests.md) — 集合 lambda 如何定稿原重载、按需请求准确体，以及如何沿原宿主保管捕获、错误与资源（active，同一父行越过停止前沿的提前批处理由 ADR-0281 部分替代）
- [ADR-0267](ADR-0267-mv-publishes-bound-source-and-storage-facts.md) — MV 如何沿原语句捕获结构化源事实、用真实存储映射解释发布并在绑定变化时重建（active；新非聚合解释键与分支存储角色由 ADR-0278 部分替代，刷新分析错误见 ADR-0410）
- [ADR-0266](ADR-0266-array-scalar-overloads-and-host-admission.md) — 数组标量重载如何共用值关系、转换与宿主准入，以及与 Trino 484 的接口差异（active）
- [ADR-0263](ADR-0263-trino-scalar-values-and-publication-eligibility.md) — Trino 标量定型、UUID 呈现与受影响 MV 的发布资格（active；发布资格和旧定义格式由 ADR-0267 部分替代；标量定型、行错误、UUID 及会话准入继续有效）
- [ADR-0256](ADR-0256-temporal-calls-freeze-overloads-and-selected-row-effects.md) — 时态调用如何冻结重载、环境和选中行错误，并以实际发布验值完成 MV 切换（active，DATE 结果越界见 [ADR-0332](ADR-0332-bind-hidden-scalars-by-purpose-and-freeze-their-environment.md)）

- [ADR-0259](ADR-0259-trino-aggregate-state-and-published-semantics.md) — 聚合所选重载如何贯穿原行更新、状态交换和实际物化发布（active；第 4、5 条中的旧解释布局与结果语义重绑由 ADR-0267 部分替代；普通近似去重状态由 ADR-0275 部分替代；原重载、行域、结果及其它聚合状态交换继续有效）
- [ADR-0255](ADR-0255-collection-calls-and-relational-sequence.md) — 集合调用、关系区间、MAP 键与复合成员判断如何保留各自的定型和执行事实（active，外层条件保护探测的规则由 ADR-0357 部分替代，保留集合定型和复合等值）
- [ADR-0265](ADR-0265-row-declarations-and-canonical-map-keys.md) — ROW 字段如何随原类型约束冻结，MAP 规范身份如何贯穿分组和分区，有序调用如何按行短路（active）
- [ADR-0270](ADR-0270-recursive-casts-and-composite-sql-predicates.md) — 嵌套转换和普通复合谓词如何保留完整类型、选行、行错误及关系需求（active）（[ADR-0473](ADR-0473-plan-subqueries-at-their-consuming-relation.md) 部分替代，保留转换和列表 IN）

- [ADR-0254](ADR-0254-exact-temporal-values-and-frozen-statement-time.md) — 精确时态值如何保留逐值时区，语句环境与规则如何在折叠、执行、存储和结果呈现之间传递（active）

- [ADR-0353](ADR-0353-check-rewrite-semantics-at-plan-construction.md) — 生成时如何保证分布式改写语义，独立片段怎样按端口、列和过滤器端点执行（active，RF 片段内容部分由 ADR-0371 替代，激活方式由 ADR-0481 退役）
- [ADR-0371](ADR-0371-bind-runtime-filters-on-fragment-endpoints.md) — FE 如何统一分配过滤器绑定编号，BE 如何只凭本地端点和部署执行（active，覆盖、归约与见证部分由 ADR-0391 替代）
- [ADR-0253](ADR-0253-aggregate-filters-select-original-rows-per-call.md) — 普通聚合怎样按原行逐调用选行，并保留分组集求值和分阶段状态来源（active，保留逐调用 FILTER 与状态语义，中间列见 ADR-0353）

- [ADR-0252](ADR-0252-trino-casts-and-row-error-scopes.md) — Trino 转换语境、完整类型与选中行错误作用域如何在编译、折叠和执行中保持一致（active，转换和错误作用域仍有效，存量退役数值身份的读取由 ADR-0346 替代）
- [ADR-0250](ADR-0250-standard-numeric-operator-semantics.md) — 标准数值怎样经共享定型和普通调用冻结，保留哪些宽数消费者（active，内部宽整数二元运算部分由 [ADR-0328](ADR-0328-unify-arithmetic-selection-and-retire-internal-wide-operators.md) 取代）（[ADR-0473](ADR-0473-plan-subqueries-at-their-consuming-relation.md) 部分替代，保留算术和普通浮点连接）
- [ADR-0328](ADR-0328-unify-arithmetic-selection-and-retire-internal-wide-operators.md) — 数值与时间算术如何共同选择重载，哪些运算保留内部宽整数身份（active）

- [ADR-0249](ADR-0249-trino-public-functions-and-internal-aggregate-identities.md) — Trino 公开候选如何尊重可见性，标准 DISTINCT 如何保留内部准确重载和状态（active，公开可见性与按消费者保留实现的规则继续有效，第 3 条去重消费者见 ADR-0358）
- [ADR-0257](ADR-0257-ordered-regexp-evaluation-and-resource-ownership.md) — 正则模式如何在原实参位置受控编译、搜索和归还资源（active）
- [ADR-0422](ADR-0422-select-regexp-programs-by-bound-operation.md) — 已绑定正则操作如何选择模式域、保留首选匹配并在回溯中停止（active）
- [ADR-0245](ADR-0245-scalar-typing-finalizes-the-original-overload.md) — 表达式层为何在转换后以原重载定稿，语句准入、实际端口和两套入口如何交接（active）
- [ADR-0244](ADR-0244-operators-are-identified-catalogue-functions.md) — 隐藏目录函数为何按身份表示运算符，如何沿普通调用迁移、渲染和折叠（active；部分替代 ADR-0242 的取负范围）

- [ADR-0269](ADR-0269-cte-multicast-freezes-exact-branches.md) — 共享 CTE 的相邻 exchange 如何融合，物理边和 Task 运行边为何沿同一受检投影绑定（active）
- [ADR-0243](ADR-0243-set-operation-shared-stages-and-exactly-once-placement.md) — 集合运算为何先转换再分区，无 split 分支为何由 Singleton source 和单副本 exchange 建立行放置（active，ALL 见 ADR-0436）
- [ADR-0242](ADR-0242-constant-folding-compiles-expression-units.md) — 常量折叠为何逐节点使用同一表达式单元、缓存结果并在规划期保留原失败语义，标量调用事实为何归表达式层（active；部分替代 ADR-0100、折叠 ADR-0191 与 ADR-0238，承接求值器 ADR-0239 的单节点入口退役条件；取负按 ADR-0244 进入普通调用折叠范围）
- [ADR-0239](ADR-0239-expression-evaluation-and-host-admission.md) — 表达式层为何共用编译与求值，如何由求值器撰写唯一调用协议并由宿主提供准入与保管（active；已接入生产路径，部分替代 ADR-0238 中求值器暂留 Execution 的安排；单节点折叠的退役条件由 ADR-0242 承接）
- [ADR-0238](ADR-0238-self-contained-expression-units-and-explicit-environments.md) — 表达式为何按自包含单元携带端口、根与调用事实，并把共享环境、关系调用和纯编译留在准确 owner（active；节点、wire 27 和编译路径已接入，求值器暂留 Execution 由 ADR-0239 部分替代，标量调用撰写所有权由 ADR-0242 部分替代）


领域哲学：SQL compiler 只消费一次 statement admission 冻结的 SQL 事实，并只产出 SQL facts；application owner 保留 session、目录观察、topology、计划编码与 lifecycle assembly。catalog、statistics 与 scan preparation 对同一表必须复用同一 exact Connector binding，缺失事实必须显式失败或保守降级，不能重新读取 latest。

- [ADR-0236](ADR-0236-installed-optimization-domains-and-partition-rank-retention.md) — 可选优化为何只在共享安装域内规划、分区限额为何共用排序名次保留作者、改写为何显式核对键等式（active，优化资格与排名定义保留，增量候选见 ADR-0420，无序独立编号见 ADR-0431）
- [ADR-0226](ADR-0226-engine-metadata-through-typed-system-relations.md) — 引擎元数据为何通过原语句的类型化批快照进入独立系统关系，名称、只读、Provider与真实退出为何各守原所有者（active；旧 SHOW 保留条款由 ADR-0232 部分替代，类型化系统关系与真实退出保留，验证范围独立核对）
- [ADR-0222](ADR-0222-session-property-declarations-and-required-constant-evaluation.md) — 会话属性为何共用唯一声明、分离四层输入与实例代次，并由原受监督 CPU 必求值后一次提交（active，补充 ADR-0100/0191/0203，Iceberg 读设置传递见 ADR-0248）
- [ADR-0287](ADR-0287-native-variant-value-and-relation-contract.md) — VARIANT 的受检值、SQL 表达式、分布式关系键与 Trino 结果怎样共用原事实（active，部分替代 ADR-0273）
- [ADR-0273](ADR-0273-native-json-values-and-binary-membership-keys.md) — JSON v1 值、原生载体、Binary membership 键与 Iceberg 目标准入（active，值格式由 ADR-0287 部分替代，InternalScalar 接收端由 ADR-0325 退役，Functions 与 Exchange 保留）
- [ADR-0220](ADR-0220-canonical-json-membership-and-utc-variant-timestamps.md) — JSON membership为何共用规范键与哈希null-aware LeftMark、JSON与VARIANT为何分析期隔离、Variant时间戳为何纯UTC渲染（active；补充ADR-0212的mark输出，原join生命周期保留）；483 JSON 等值由 ADR-0273 部分替代)
- [ADR-0218](ADR-0218-sql-output-declarations-and-stored-view-analysis.md) — SQL 为何分离自然名称、内部标签与冻结根，并从同版本完整事实分析视图声明（active；应用接线与验证状态独立核对，部分替代 ADR-0095 的 MV String 例外）
- [ADR-0192](ADR-0192-provider-work-units-share-one-runtime-split-path.md) — Provider 工作单元为何统一走 runtime split，单例提示为何只影响放置，分布聚合与恢复为何各守原 owner（active）
- [ADR-0191](ADR-0191-frozen-fold-facts-and-shared-compiled-evaluation.md) — 折叠为何保留真实 binding、共享转换与 typed 失败，兼容材料为何只保留真实 owner（active；COW 专属声明、物化与赋值接缝由 ADR-0233 部分替代；专用折叠请求、FE 投影与单节点入口由 ADR-0242 部分替代）
- [ADR-0185](ADR-0185-compiled-packages-are-the-sole-static-plan-path.md) — 静态计划为何只走 compiled package，能力缺口为何以准确拒绝与完整失败账交接，最终为何仍须全量清账（active；部署兼容材料由 ADR-0295 部分替代，compiled package 路径与自报保留）
- [ADR-0224](ADR-0224-mv-document-capacity-comes-from-real-boundaries.md) — ProviderRead 命名空间为何保留版本累计事实而撤销独立字节配额，冻结策略变化为何沿既有 plan revision 隔离原生岛（active；其余资源门、单值表示与唯一 compiled 路径保留；薄清单条目/名字/token固定界由 ADR-0227 部分替代，其余文档边界保留，旧 P 的 u16 来源数例证由 ADR-0326 替代）
- ADR-0073 — SQL compiler 为何先完成全部 binding 分析物化、再冻结 statistics 并以无 catalog 的第二阶段优化封存（active）
- ADR-0040 — SQL compiler 为何先完成依赖倒置闭包、再进行独立 crate 物理迁移（active）
- ADR-0153 — 完成的 PhysicalPlan 为何是唯一静态执行权威，首次 Task 提交为何关闭替换窗口（active；其中「首次提交关闭替换窗口 / DispatchSeal」规则已由 ADR-0161 的一次激活与固定版本恢复替换，表达式节点数与深度限制由 ADR-0388 撤销，其余仍有效）
- [ADR-0100](ADR-0100-constant-folding-reuses-execution-kernels-through-an-injected-port.md) — 常量折叠为何复用执行语义，并对无法一致表示的结果拒绝折叠（active；请求词汇与旧实现映射由 ADR-0191 部分替代，端口和无状态单例由 ADR-0242 部分替代；规则阶段、可选求值和结果准入保留）
- ADR-0145 — 查询语义为何先于 per-attempt execution access 冻结，重试为何不得重新规划或携带秘密（active）

- [ADR-0161](ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md) — 纯本地程序为何分离 Task 接管、安装、覆盖观察与实际收敛（active，参与建立和关闭由 ADR-0350 部分替代，保留接管与安装的区别、域顺序和实际退出，第 9 条的换轮许可由 ADR-0329 部分替代，读取封口与逻辑业务结论边界由 ADR-0198 扩为通用计算就绪及独立语句结果，覆盖观察与累计围栏的表示由 [ADR-0315](ADR-0315-resume-task-observation-by-source-revision.md) 部分替代，准确身份、Accepted/Installed、接管与 Quiesce 同序及实际收敛保留）（ADR-0335 部分替代，保留安装、生命周期与边关闭，准备调度与交接由 ADR-0378 替代）
- [ADR-0315](ADR-0315-resume-task-observation-by-source-revision.md) — Task 状态按源修订号续接，按代维护书签，应用前核对回执容量（active，部分替代 ADR-0161，节点进展见 ADR-0347，围栏与成员推断见 ADR-0350，控制记录内存归属由 [ADR-0373](ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md) 替代）

- ADR-0176 — 递归执行语义为何与准确布局、实际编码、来源字段及独立构造责任分离（active）

#### 历史

- ADR-0158 — Task 创建为何只冻结一次、按准确 identity 与生命周期重放，逻辑执行为何只激活一次计划；准确文件 ADR-0158-task-creation-is-frozen-once-and-replayed-by-identity.md（superseded → ADR-0161；原固定描述符/单操作固有上限表述另由 ADR-0227 部分替代）

- ADR-0050 — sealed DistributedPlan 为何以 logical mutation effect 与 opaque provider route 服务跨 owner encoder（superseded → ADR-0153）
- ADR-0025 — SQL compiler 为何以显式 request、immutable snapshots 与 post-compile binding context 形成唯一入口（superseded → ADR-0073）
- ADR-0042 — sealed DistributedPlan 为何以单一只读契约服务跨 owner encoder（superseded → ADR-0050）
### sql-language

- [ADR-0435](ADR-0435-combine-json-table-paths-inside-the-call.md) — PLAN 的父子去留与兄弟组合为何由标量决定，乘积怎样按页展开（active，部分替代 ADR-0433 的共用数组）
- [ADR-0433](ADR-0433-return-nested-json-table-rows-from-one-call.md) — NESTED PATH 的整棵路径树为何一次求值，各层怎样展开、补父行和拼接兄弟（active，部分替代 ADR-0432 的结果形状，组合方式见 ADR-0435）
- [ADR-0432](ADR-0432-expand-json-table-through-path-items.md) — JSON_TABLE 的根路径、按页展开和逐列取值分别由谁负责（active，项的结果形状和嵌套路径见 ADR-0433）
- [ADR-0431](ADR-0431-own-ordinality-in-the-expansion-host.md) — UNNEST 的序号由谁生成，跨页时如何区分真实位置与左连接补行（active）
- [ADR-0428](ADR-0428-resolve-upstream-materialized-views-from-state-bindings.md) — 系统表上游列在何时返回 SQL NULL、空数组或完整公开名（active，部分替代 ADR-0232 第 7 条）
- [ADR-0390](ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md) — 输出别名为何只在 ORDER BY 中可见，排序键和 FULL JOIN USING 的公共列怎样绑定（active，部分替代 ADR-0153 的表达式节点数与深度限制）
- [ADR-0298](ADR-0298-bind-trino-session-properties-to-role-and-query-owners.md) — Trino 会话声明如何结合角色缺省、语句期限及递归收敛探测（active，部分替代会话属性 ADR-0222 第 9 条）

- [ADR-0289](ADR-0289-scalar-sql-json-path-is-a-checked-call-request.md) — 三个 SQL/JSON 标量入口如何共用路径、行错误及原有求值规则（active）

领域哲学：SQL语言事实由自有parser及其source span定义；持久化定义保存用户有效原文与创建时解析上下文，不保存
normalizer、AST mutation或printer生成的内部表示。运行期可以按请求派生typed/canonical facts，但派生物不能反向成为
语言或durable authority。

- [ADR-0261](ADR-0261-trino-sql-without-syntax-extensions.md) — Trino SQL 为何使用单一文法并退役覆盖写扩展，能力准入如何保留原所有者（active；部分替代 ADR-0241）
- [ADR-0258](ADR-0258-prepared-sql-request-snapshots-and-semantic-authors.md) — 预编译语句为何依赖请求定义快照、原参数位置以及 SchemaOnly 描述（active；实现与验证状态独立核对）
- [ADR-0255](ADR-0255-collection-calls-and-relational-sequence.md) — 公开集合签名和关系 `TABLE(sequence(...))` 如何独立绑定（active）
- [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) — Iceberg 元数据维护为何由原语句和准确表对象授权，如何保留 Trino 结果形状、完整有效文件集合与已确认删除事实（active；部分替代 ADR-0110/0198 的显式扫描和自有 ref 条款，以及 ADR-0111/0114/0232 的首次观察状态。内建无表锚 CTAS 扫描由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）
- [ADR-0241](ADR-0241-sole-trino-sql-dialect-and-closed-syntax-extensions.md) — Trino SQL 为何是唯一文法，语法扩展、AST 差异、能力准入与 printer 的边界（active；补充 ADR-0090／0101／0231。扩展清单由 [ADR-0261](ADR-0261-trino-sql-without-syntax-extensions.md) 清空，AST、printer 与准入规则继续有效）
- [ADR-0232](ADR-0232-statement-owned-maintenance-statistics-and-state-surfaces.md) — 维护与统计为何归原语句执行，取消为何保留原 Source 至真实退出，状态为何分别由统计、MV 系统关系与管理 API 提供（active；部分替代 ADR-0169/0111/0226，GC Accelerator 由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，Catalog 准入与三态 publication 保留，上游列读取条件与 NULL 规则见 ADR-0428）
- [ADR-0222](ADR-0222-session-property-declarations-and-required-constant-evaluation.md) — 会话属性为何共用唯一声明、分离四层输入与实例代次，并由原受监督 CPU 必求值后一次提交（active；补充 ADR-0100/0191/0203，optional folding 与原协议生命周期保留，Iceberg 读设置传递见 ADR-0248）
- [ADR-0287](ADR-0287-native-variant-value-and-relation-contract.md) — VARIANT 的受检值、SQL 表达式、分布式关系键与 Trino 结果怎样共用原事实（active，部分替代 ADR-0273）
- [ADR-0273](ADR-0273-native-json-values-and-binary-membership-keys.md) — JSON v1 值、原生载体、Binary membership 键与 Iceberg 目标准入（active，值格式由 ADR-0287 部分替代，InternalScalar 接收端由 ADR-0325 退役，Functions 与 Exchange 保留）
- [ADR-0220](ADR-0220-canonical-json-membership-and-utc-variant-timestamps.md) — JSON membership为何共用规范键与哈希null-aware LeftMark、JSON与VARIANT为何分析期隔离、Variant时间戳为何纯UTC渲染（active；补充ADR-0212的mark输出，原join生命周期保留）；483 JSON 等值由 ADR-0273 部分替代)
- [ADR-0217](ADR-0217-sole-trino-entry-and-application-owned-completion.md) — 客户端为何只保留 Trino，命令形状、领域计数与协议投影为何各有原作者，计数数据页为何仍须终页确认（active；部分替代 ADR-0102/0172/0095/0203，原授权、查询期限、typed 事实与实际退出保留，Scalar 输出由 ADR-0325 退役）（ADR-0335 部分替代，保留命令计数和效果）。ADR-0334 部分替代，唯一 Trino 协议和完成投影保留（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，规则 6 的语句等待有界，保留完成投影与页重放）
- [ADR-0203](ADR-0203-client-result-presentation-and-trino-paged-delivery.md) — 客户端结果为何由 FE 冻结呈现族、BE 根任务编码，并以页确认决定 Trino 送达、重放与唯一结算；会话值、变化与查询身份归原应用 owner（active；实现与验证状态独立核对；双族过渡与完成投影由 ADR-0217 部分替代，原查询期限与实际退出规则保留）（ADR-0335 部分替代，保留呈现与重放）。ADR-0334 部分替代，页确认和结算保留。（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新终页交付责任，保留页身份和重放）
- ADR-0090 — MV/View定义为何持久化用户有效SQL原文与解析上下文，而不是AST Display（active）
- ADR-0101 — SQL 语言权威 为何分离 parser、SQL semantic value 与 Frontend application request（active）

### map-semantics

- [ADR-0263](ADR-0263-trino-scalar-values-and-publication-eligibility.md) — Trino 标量定型、UUID 呈现与受影响 MV 的发布资格（active；发布资格和旧定义格式由 ADR-0267 部分替代；标量定型、行错误、UUID 及会话准入继续有效）
领域哲学：Map 键域在构造时成立，不能由写出路径或运行时字段放宽来补救。非空且唯一是值语义；构造拒绝与具有明确优先级的合并分开，唯一性复用 GROUP BY 规范键等价。实施覆盖必须如实记录，局部入口的校验不代表所有生产者已经收敛。

- [ADR-0259](ADR-0259-trino-aggregate-state-and-published-semantics.md) — MAP 聚合空结果、所选状态以及已发布聚合语义的准入（active；第 4、5 条中的旧解释布局与结果语义重绑由 ADR-0267 部分替代；普通近似去重状态由 ADR-0275 部分替代；原重载、行域、结果及其它聚合状态交换继续有效）
- [ADR-0265](ADR-0265-row-declarations-and-canonical-map-keys.md) — MAP 键关系如何贯穿查找、规范身份、分组和分区（active）
- [ADR-0255](ADR-0255-collection-calls-and-relational-sequence.md) — 构造、DDL 属性和聚合如何共用 MAP 键契约，查找如何沿普通等值（active；部分替代 ADR-0183 的作者及判重合同）
- [ADR-0183](ADR-0183-map-keys-are-non-null-and-unique.md) — Map 键为何非空且唯一，构造拒绝为何与合并优先级分开（active；键域和合并规则保留，构造作者及判重合同见 ADR-0255）

### runtime-role

- [ADR-0452](ADR-0452-report-statement-progress-and-usage-from-the-original-statement.md) — 系统表、详情、分页和集群首页的语句进展与用量由谁提供，结束、裁剪和迟到报告后怎样保持一致（active，ADR-0466 替代裁决 9 的节点状态部分，补充 ADR-0312、ADR-0416、ADR-0432）
- [ADR-0465](ADR-0465-describe-client-queries-from-facts-fixed-on-the-original-statement.md) — 网页的查询列表和详情由哪些事实组成，何时定稿，`infoUri` 指向哪里（active，部分替代 ADR-0312 裁决 1 的链接部分，补充 ADR-0452）
- [ADR-0466](ADR-0466-read-node-details-on-demand-and-name-process-memory-as-heap.md) — 网页的节点详情由谁读取，没有 JVM 时堆字段填什么，谁能看到节点上的查询（active，部分替代 ADR-0452 裁决 9，补充 ADR-0341、ADR-0432）
- [ADR-0471](ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md) — 网页的执行图和 Task 明细由谁保管、怎样编号，公开明细与内部统计各保留多久（active，部分替代 ADR-0350 第 7 条的保留期和 ADR-0401 裁决 3 的单次重试，补充 ADR-0456、ADR-0465，首次输出执行的阶段号见 [ADR-0476](ADR-0476-number-public-stages-from-the-root-of-the-plan.md)）
- [ADR-0432](ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md) — 浏览器界面由谁提供，界面登录与 SQL 认证共用什么，查询权限在何时判断（active，补充 ADR-0334、ADR-0357、ADR-0362）
- [ADR-0420](ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md) — 行过滤和列掩码在哪一层求值，受影响的物化结果何时能复用（active，部分替代 ADR-0398 裁决 6）
- [ADR-0407](ADR-0407-authorize-materialized-view-refreshes-as-the-caller.md) — 刷新物化视图从谁的权限开始，经过嵌套视图时检查到哪一层（active，部分替代 ADR-0398）
- [ADR-0417](ADR-0417-separate-coordination-from-statements-and-worker-execution.md) — 排空期间如何保留原语句的执行入口和首次终页交付（active，部分替代 ADR-0144）
- [ADR-0406](ADR-0406-settle-http-results-on-the-original-statement-and-drive-commands-independently.md) — HTTP 取页、原语句首因与命令退出怎样衔接，清理何时交接或保管（active，部分替代写者 ADR-0370 裁决 1 的激活计算位置）
- [ADR-0396](ADR-0396-retry-root-reads-and-succeed-after-delivering-end.md) — Root 读取短暂失败时怎样恢复，查询在哪一刻算成功，关闭节点要不要先等结果读取停下（active，部分替代 ADR-0350 第 5 条的读取封口）
- [ADR-0398](ADR-0398-compute-materialized-views-as-their-owners.md) — 物化视图如何授权创建、读取、转让、私有表和改写（active，部分替代 ADR-0362 和 ADR-0369，裁决 1 的刷新身份与裁决 2 由 ADR-0407 替代，裁决 6 的候选资格由 ADR-0420 替代）
- [ADR-0383](ADR-0383-keep-status-subscriptions-on-fixed-connections.md) — 长状态订阅为何固定使用 4 条连接且不限流数，连接窗口和保活时长怎样与它配合（active，部分替代 ADR-0350 第 3、4 条和 ADR-0360 第 2 条）
- [ADR-0392](ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md) — 语句何时等待 Worker 上线，每段执行由谁从受理负责到结束，放置中途取消时谁释放材料（active，部分替代 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 的准备归属与停机次序）
- [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) — FE 协调线程如何推进每段执行，原语句结束等待后谁继续关闭节点（active，受理、放置与停机首步见 ADR-0392，复核 ADR-0355 的调度与保管边界，保留独立监督，关闭记录合并见 [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md)，取批作业 panic 的处理见 [ADR-0399](ADR-0399-let-the-execution-writer-own-split-assignment.md)）（激活的同步计算见 ADR-0406，保留原作业和单写者）
- [ADR-0362](ADR-0362-authorize-original-operations-with-role-local-policies.md) — 原语句、元数据和查询控制如何使用可刷新的系统与实例策略（active，部分替代 ADR-0102、0334、0335，保留原取消、认证、登记与结算）
- [ADR-0360](ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md) — 连接池如何独立完成首拨，调用者如何结算各次发送并在失效时按节点接续关闭（active，部分替代 ADR-0355 第 3 条。长订阅不再等待归还的流位，见 [ADR-0383](ADR-0383-keep-status-subscriptions-on-fixed-connections.md)）
- [ADR-0355](ADR-0355-supervise-role-coordination-separately-from-query-execution.md) — 角色如何独立调度成员观察、控制首拨与公告，按原期限收取作业（active，部分替代 ADR-0211，原任务结算和保管继续有效，首拨归属与撤回后的处理见 ADR-0360，FE 逻辑执行迁移复核见 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md)）

- [ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) — 查询级失败域与有界等待，如何结算原语句、移交等待责任、区分本地分离与实际退休并限制角色关闭等待（active，部分替代 ADR-0198、0217、工作凭证 ADR-0218 和 ADR-0237）（算子工作不再保留未决退出，由 ADR-0387 更新）（Root 编码由 ADR-0393 更新）（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新实际作业监督方式，保留首因、限时等待和真实退出）
- [ADR-0468](ADR-0468-look-up-ldap-groups-under-shared-directory-rules.md) — 登录与取组怎样共用目录连接规则，目录答不出时何时算没有组、何时让请求失败（active，补充 ADR-0334 和 ADR-0357）
- [ADR-0357](ADR-0357-own-directory-logins-and-verification-keys-per-role.md) — 角色如何共享目录登录、选择验签资源及监督密钥轮换与退出（active，补充 ADR-0334，取组和连接规则见 ADR-0468）
- [ADR-0444](ADR-0444-authenticate-oauth2-access-tokens-at-the-coordinator.md) — FE 如何区分 OAuth2 与 JWT，保留挑战顺序并交接已映射身份（active）
- [ADR-0447](ADR-0447-deliver-browser-login-results-on-the-original-coordinator.md) — CLI 与 JDBC 如何从原 FE 取得浏览器授权结果并独立重发 SQL（active）
- [ADR-0457](ADR-0457-renew-coordinator-sessions-before-sql-admission.md) — FE 怎样验证会话、按需续期并把重发留给客户端（active）
- [ADR-0459](ADR-0459-authorize-session-changes-as-the-original-user.md) — SQL 切换身份时由谁判权，排队期间哪些事实保持不变，客户端如何取得成功效果（active）
- [ADR-0334](ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md) — 角色主监听怎样取得客户端身份、冻结语句用户和组并隔离节点公告与数据源凭据（active，部分替代 ADR-0203、0217、角色配置 0282 和 0310）（保留认证和登记，冒充及查询权限见 ADR-0362）

领域哲学：生产运行时只由 FE/BE 角色组成。FE 拥有 SQL admission 和
全局协调，BE 拥有本地执行；all-in-one 仅为测试便利且不得改变这条边界。
外部系统经 Connector 接入，不以 inbound 兼容 server、daemon 或全局 bridge
混入角色生命周期。当前 Server 的封闭 provider 集合是 Iceberg、MySQL 和 Paimon。
StarRocks 已废弃且没有 active read capability。


- [ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md) — 语句如何只排队一次、何时取尽并归还许可，以及实际资源如何独立退出（active，普通分派许可与队列由 ADR-0350 部分替代，保留语句许可结算和资源背压，取代 ADR-0230）（保留排队与结算，首次领取及取消授权见 ADR-0362）（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新准入和结果的观察来源，保留单次授予及结算条件。单一全局组仅适用于默认模式，见 ADR-0422）
- [ADR-0321](ADR-0321-use-catalog-commit-conditions-for-iceberg-refs.md) — Iceberg ref 单次发布、expire 逐轮提交条件与丢失 ref 的回收审计（active，取代 ADR-0179 第 6 条的本地表级协调与 ADR-0317 第 2 条的 Iceberg 待迁出项）
- [ADR-0317](ADR-0317-own-coordinator-executors-by-responsibility.md) — FE 按 owner 分派弹性工作、统一定长 CPU 等位，并沿原作业观察退出（active；部分替代 ADR-0198 的同步执行器固定容量，延续 ADR-0147 的准入与 ADR-0218 的原义务保管。Iceberg 已知待迁出项由 ADR-0321 完成，叶子作业规则保留）
- [ADR-0217](ADR-0217-sole-trino-entry-and-application-owned-completion.md) — 客户端为何只保留 Trino，命令形状、领域计数与协议投影为何各有原作者，计数数据页为何仍须终页确认（active；部分替代 ADR-0102/0172/0095/0203，原授权、查询期限、typed 事实与实际退出保留，Scalar 输出由 ADR-0325 退役）（ADR-0335 部分替代，保留命令计数和效果）。ADR-0334 部分替代，唯一 Trino 协议和完成投影保留（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，规则 6 的语句等待有界，保留完成投影与页重放）。保留 Trino 单入口，MySQL 存储与专项夹具条款由 ADR-0343 取代
- [ADR-0203](ADR-0203-client-result-presentation-and-trino-paged-delivery.md) — 客户端结果为何由 FE 冻结呈现族、BE 根任务编码，并以页确认决定 Trino 送达、重放与唯一结算；会话值、变化与查询身份归原应用 owner（active；实现与验证状态独立核对；双族过渡与完成投影由 ADR-0217 部分替代，原查询期限与实际退出规则保留）（ADR-0335 部分替代，保留呈现与重放）。ADR-0334 部分替代，页确认和结算保留。（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新终页交付责任，保留页身份和重放）
- ADR-0112 — FE/BE 角色启动、management surface 与 ephemeral backend membership 为何保持同一启动路径（active，公告传输由 ADR-0310 部分替代）
- ADR-0118 — Iceberg catalog 语义为何收敛到一个 provider-private owner，并以 operation-shaped admission 取代能力表（active）
- [ADR-0381](ADR-0381-announce-worker-shutdown-before-draining.md) — worker 远程下线时怎样先离开放置再等工作结束，由谁授权（active，部分替代 ADR-0121 的远程排空前提与 ADR-0295 的状态取值）
- [ADR-0121](ADR-0121-frontend-serving-lifecycle-and-admission-drain.md) — FE serving lifecycle 为何用单向 admission drain、而不是 connection shutdown 或远程 management mutation（active，worker 远程下线由 [ADR-0381](ADR-0381-announce-worker-shutdown-before-draining.md) 部分替代，FE 排空规则保留）（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新语句与终页排空条件，保留单向关闭）
- [ADR-0124](ADR-0124-native-compatibility-islands-and-ingress-admission.md) — Native 入口如何依靠准确角色、参与和路由身份（active；部署准入和就绪由 ADR-0295 部分替代，独立 Exchange 路由核对保留）
- ADR-0147 — 进程本地工作治理为何分离责任、准入、资源与结果信用，并由 Application Host 持有唯一 owner（active）（ADR-0335 部分替代，本机责任和资源归属继续适用）
- ADR-0152 — 后端如何告诉前端它还记得哪些准入决定：凭据为何是账本下界而不是一个要相等匹配的当前值（active）
- ADR-0156 — Connector 操作控制与执行资源为何分离，并在 BE 准入后绑定（active）（读取载荷尺寸由 ADR-0347 更新，操作控制和准入后绑定保留）（部分由 ADR-0380 更新）
- [ADR-0158](ADR-0158-bounded-parquet-range-preparation.md) — Parquet 扫描为何由共享 Range 服务派发，并由单一 B/N 后继窗口维持顺序与责任（active；其「同步 reader 占用扫描线程」的妥协已由 ADR-0159 兑现，ADR-0450 调整预取归属和解码并发，保留共享 Range 服务及推测预算）

#### 历史

- ADR-0026 — 为何退役 StarRocks-compatible backend runtime role，并把 StarRocks 限定为外部 Connector（superseded → ADR-0108）
- ADR-0108 — native FE/BE role launch、management surface 与双配置 all-in-one（superseded → ADR-0112）

### rpc-transport-security

领域哲学：RPC 传输 先证明 caller 属于 deployment，再由 TLS 选择性提供 channel confidentiality、
integrity 与 server identity。transport proof 不取代 topology、lifecycle、Protocol 或 SQL authorization；
plaintext 的残余风险必须可见，TLS profile 与证书/endpoint identity 必须是 closed contract，不能以 fallback、
system default 或 role-local source 偷偷扩张。

- ADR-0110 — RPC 调用方认证为何采用 mandatory JWT、authenticated plaintext 默认与 optional TLS（active）

### backend-architecture

- [ADR-0378](ADR-0378-run-worker-node-executions-with-one-writer.md) — Worker 如何分开进程控制、节点写者与 Task 执行作业（active，承接 ADR-0211 剩余的 BE 职责）
Worker 负责接管、重放与退出。RPC 负责监听、收发与传输事实。执行宿主通过端口调用对等发送。
角色组合层连接这些能力。生产依赖图约束调用方向。

- [ADR-0353](ADR-0353-separate-worker-rpc-from-role-policy-and-execution.md) — WorkerService 如何按端点接收调用，谁决定重放并承担执行与退出（active，部分替代 ADR-0091、ADR-0297）（缓冲容量规则见 ADR-0365）
- ADR-0091 — Backend 模块为何按领域 owner 归位，并保留窄 RPC 基础设施（active，适配器与宿主的目录分工见 ADR-0353）

#### 历史

- [ADR-0211](ADR-0211-deterministic-control-runtime-and-task-ownership.md) — 共同控制运行时如何保管工作与终态记录（superseded → [ADR-0378](ADR-0378-run-worker-node-executions-with-one-writer.md)，FE 调度见 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md)）

### cluster-membership

- [ADR-0360](ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md) — 连接池如何独立完成首拨，调用者如何结算各次发送并在失效时按节点接续关闭（active，部分替代 ADR-0355 第 3 条。长订阅不再等待归还的流位，见 [ADR-0383](ADR-0383-keep-status-subscriptions-on-fixed-connections.md)）
- [ADR-0355](ADR-0355-supervise-role-coordination-separately-from-query-execution.md) — 角色如何独立调度成员观察、控制首拨与公告，按原期限收取作业（active，部分替代 ADR-0211，原任务结算和保管继续有效，首拨归属与撤回后的处理见 ADR-0360，FE 逻辑执行迁移复核见 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md)）

领域哲学：外部 orchestrator 是 backend desired lifecycle 的唯一权威；Frontend 只保存可丢失的
announce、heartbeat 与发布版本观察，并从中派生可调度 topology。core 只消费稳定的
`BackendTopologyPort`，不保留 metadata bridge、global registry、seed 或 durable membership fallback；多 FE
fencing/takeover 仍须单独裁决。

- [ADR-0310](ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md) — worker 如何经主 HTTP 公告控制地址，以及 coordinator 如何从拉取决定资格和进程替换（active，集群管理版本由 ADR-0329 部分替代，部分替代 ADR-0111 和 ADR-0112）（ADR-0335 部分替代，保留登记、身份和过期规则）。ADR-0334 部分替代，公告认证和成员拉取保留。
- [ADR-0381](ADR-0381-announce-worker-shutdown-before-draining.md) — worker 远程下线时怎样先离开放置再等工作结束，由谁授权（active，部分替代 ADR-0121 的远程排空前提与 ADR-0295 的状态取值）
- [ADR-0295](ADR-0295-admit-native-backends-by-release-version.md) — FE 如何按发布版本准入 BE，以及如何用整组重启或外部蓝绿升级（active，部分替代 ADR-0124 与 ADR-0185）（发布版本准入保留，执行格式修订规则由 ADR-0309 部分替代）（节点状态取值由 ADR-0381 更新）
- [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) — 已认证 BE 如何交换不可变 catalog 清单，并按 fragment 需求获得放置资格（active）
- ADR-0106 — RPC wire 分层、terminal content identity 与 Backend RF correctness owner（active）
- ADR-0112 — FE/BE 角色启动、management surface 与 ephemeral backend membership 为何保持同一启动路径（active，公告传输由 ADR-0310 部分替代）
- [ADR-0111](ADR-0111-backend-self-registration-and-pre-ready-replanning.md) — Backend 为何以自注册、精确 heartbeat 与 pre-ready 完整重规划取代 durable membership（active；ControlReady 前整体重规划/变更执行重试由 ADR-0198 部分替代，原推送登记由 ADR-0310 替代，外部成员管理与精确进程身份保留）
- [ADR-0124](ADR-0124-native-compatibility-islands-and-ingress-admission.md) — Native 入口如何依靠准确角色、参与和路由身份（active；部署准入和就绪由 ADR-0295 部分替代，独立 Exchange 路由核对保留）

#### 历史

- ADR-0013 — backend membership 为何由 frontend StateStore 单独持久化（superseded → ADR-0111）
- ADR-0103 — 中央 Provider wire authority 与同构 Native build admission 为何统一由 Protocol 和 Frontend topology 拥有（superseded → ADR-0105）
- ADR-0105 — Provider wire authority 为何与 SPI domain carrier 分离、但仍保持单一 Protocol digest（superseded → ADR-0106）

### catalog-attachment


领域哲学：生产目录来自各角色的本地文件，开发动态目录来自 FE 进程内定义。
定义、来源条目和运行代际分别识别。发布定义后仍须装载并核对准确投影，区分缺失与不可用。
删除仅退役命中的目录实例，保留原读取和湖上对象。

- [ADR-0412](ADR-0412-publish-development-catalogs-after-materialization.md) — 开发目录何时公开，删除和重建如何影响正在绑定与已绑定的读者（active，部分替代 ADR-0343 第 2 条与 ADR-0130 的首次装载回执）
- [ADR-0343](ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md) — FE 如何脱离通用存储并从湖上恢复 MV（active，开发目录的发布顺序见 ADR-0412）
- [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) — 生产角色本地文件与开发 FE 内存如何提供准确目录（active，替代 ADR-0115）。保留角色配置与代际，其他持久状态族说明由 ADR-0343 取代
- [ADR-0226](ADR-0226-engine-metadata-through-typed-system-relations.md) — 引擎元数据为何通过原语句的类型化批快照进入独立系统关系，名称、只读、Provider与真实退出为何各守原所有者（active；旧 SHOW 保留条款由 ADR-0232 部分替代，类型化系统关系与真实退出保留，验证范围独立核对）
- [ADR-0316](ADR-0316-drop-uses-catalog-facts.md) — DROP 使用原 catalog generation 的登记事实，MV 在使用时验证来源资格（active，替代 ADR-0116）
- [ADR-0116](ADR-0116-drop-catalog-reference-check-is-best-effort.md) — `DROP CATALOG` 的历史 MV 引用预检（superseded by ADR-0316）

历史：

- ADR-0115 — catalog 期望态为何收敛为单一 typed 快照与原互斥来源（superseded → [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md)）
- ADR-0066 — 外部 catalog attachment 为何由 StateStore 单一持久化、各 FE 只派生只读投影（superseded → ADR-0115）

### frontend-state-families

领域哲学：湖上语义由 Provider 核验。进程内状态按各服务的来源、寿命与退出条件验证。

- [ADR-0343](ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md) — FE 如何脱离通用存储并从湖上恢复 MV（active，开发目录的发布顺序见 ADR-0412）
- ADR-0117 — 本地 view registry 为何是进程运行态而非 frontend durable 真源（active）

#### 历史

- [ADR-0114](ADR-0114-closed-frontend-state-family-manifest.md) — FE 状态族清单、持久前缀与扫描（superseded → ADR-0343）

### frontend-durable-records

领域哲学：Frontend durable record 的正确性以最终可持久化的完整表示为准，而不是以 wire payload 或字段的局部长度为准。
不透明字节必须有界、使用单一 canonical 表示并在日志中脱敏；所有记录写入在外部副作用前经过实际编码预算校验。
MV 文档按 ADR-0224 的实际格式及服务约束处理。FE 不维护本地记录库。

- [ADR-0343](ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md) — FE 如何脱离通用存储并从湖上恢复 MV（active，开发目录的发布顺序见 ADR-0412）
- [ADR-0224](ADR-0224-mv-document-capacity-comes-from-real-boundaries.md) — MV 文档为何不自设容量额度、读方为何覆盖写方、REST 为何按期望值核验并把 413 归为确定拒绝（active；部分替代 ADR-0180 的额度与首条重评条件，以及 REST 会话版 ADR-0175 的属性保留量与拒绝集；原存放、身份、生命周期、认证与路由保留；薄清单条目/名字/token固定界由 ADR-0227 部分替代，其余文档边界保留，旧 P 的 u16 来源数例证由 ADR-0326 替代）
- ADR-0074 — Frontend durable record 为何统一采用有界 canonical 编码与整记录预算（active）
- [ADR-0338](ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md) — FE 按来源反查并回湖核验 MV，角色启动移除本地库（active，部分替代 ADR-0294、0122、0143）。保留湖上核验和旧键拒绝，通用库保留条款由 ADR-0343 取代。后台发现和重启后的冷索引窗口由 ADR-0344 补充裁决。答复空间规则由 ADR-0374 取代，公开名上限和资格核验保留

#### 历史

- ADR-0143 — 存储实例签发的尝试与提交核实（superseded → ADR-0343）

### frontend-dml

- [ADR-0458](ADR-0458-route-ordered-merge-actions-by-target-position.md) — MERGE 如何按目标位置汇合，按子句判重并分别计算动作数和旧位置发送次数（active，部分替代 ADR-0219）
- [ADR-0453](ADR-0453-bind-iceberg-row-changes-to-the-target-version.md) — Iceberg 行变更如何绑定目标版本和赋值位置，升级旧行怎样继承序列号（active，部分替代 ADR-0219、ADR-0233）
- [ADR-0380](ADR-0380-keep-mutation-plans-in-the-statement-and-share-writer-preparation.md) — 语句持有变更计划和提交证据，Task 共享写入准备，按实际消息和内存处理载荷（active，部分替代 ADR-0024、ADR-0156、ADR-0271）
领域哲学：frontend 的受监督语句任务拥有 DML 编排与累计结果，原始 publication custody 不依附可丢弃的会话等待栈；Provider 保留准确外部效果与必要收尾真相。异步执行不提供跨崩溃接管。typed engine port 连接领域执行，计算就绪与提交、诊断、回收分别推进。持久化 INSERT 当前只支持
Iceberg；Paimon 仅支持已声明的只读快照，StarRocks 已废弃且不能恢复内部表或 server runtime。每次写入必须复用 admission 冻结的 immutable request identity；跨 crate 只传中立 DTO 与 opaque
handles，不以 service locator、core callback、metadata fallback 或公共 SPI 模糊 owner。

- [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) — REST CTAS 如何在最终位置使用标准建表事务、将同名竞争投影为已知拒绝并按对象交接清理权（active）（建表事务与追加条件由 [ADR-0468](ADR-0468-publish-iceberg-replacements-against-the-original-table.md) 部分替代，保留紧凑接收和精确清理）
- [ADR-0468](ADR-0468-publish-iceberg-replacements-against-the-original-table.md) — Iceberg 建表如何选择事务，已有表替换如何保留原身份并校验在途写入（active，部分替代 ADR-0262）
- [ADR-0471](ADR-0471-bind-historical-reads-and-change-windows-before-write-analysis.md) — 按语句时间绑定历史版本，写入复用查询的变更窗口描述和权限检查（active）
- [ADR-0475](ADR-0475-resolve-rest-names-and-publish-native-table-transfers.md) — REST 如何解析多级名称、发布原生改名与登记、区分注销和删除并保留未决请求（active，部分替代 Iceberg ADR-0175、ADR-0176）
- [ADR-0233](ADR-0233-iceberg-mor-only-and-provider-owned-write-validation.md) — Iceberg UPDATE/MERGE 为何统一 MOR、表属性为何不选算法、完整 V/W/T、可达字节与赋值 NULL 为何由原写入作者验证（active；替代 ADR-0063，部分替代 ADR-0049/0055/0191/0221 的 COW 接缝，其余 Provider、折叠与共享 codec 规则保留） ADR-0453 扩展 V2 写入，保留 MOR 与类型校验。
- [ADR-0222](ADR-0222-typed-task-summaries-and-per-kind-completion.md) — summary 为何按封闭种类声明准确作者、先冻结贡献单位、逐种类公平归并并独立核对 Root 与 Task 完成（active；补充 ADR-0206/0208，原发布、严格消费与真实退出保留；生产节点作者一项由 ADR-0278 部分替代）
- [ADR-0219](ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md) — Iceberg lineage 为何只认格式版本、MV为何观察所选快照范围、重复匹配为何按物理行与子句判重并由规划声明Trino错误（active；部分替代ADR-0055的属性准入历史，Provider策略与SQL谓词所有权保留） ADR-0430 保留写入与重复匹配规则，MV 维护按算法检查行谱系。 ADR-0453 替代写入版本和旧文件序列号规则，保留判重。 ADR-0458 将动作码改为子句序号。
- [ADR-0217](ADR-0217-sole-trino-entry-and-application-owned-completion.md) — 客户端为何只保留 Trino，命令形状、领域计数与协议投影为何各有原作者，计数数据页为何仍须终页确认（active；部分替代 ADR-0102/0172/0095/0203，原授权、查询期限、typed 事实与实际退出保留，Scalar 输出由 ADR-0325 退役）（ADR-0335 部分替代，保留命令计数和效果）。ADR-0334 部分替代，唯一 Trino 协议和完成投影保留（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，规则 6 的语句等待有界，保留完成投影与页重放）
- [ADR-0206](ADR-0206-frozen-write-placement-and-task-completion-assembly.md) — change-stream 写入为何从同一冻结图独立绑定放置、实际 driver、准确 summary 来源和 strict 成功尾部，再交原 FE publication（active；补充 ADR-0208 与 ADR-0198，不替代 Provider 或发布 owner）
- [ADR-0198](ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) — 各分布式意图为何共用逻辑执行 owner，分离计算就绪、累计效果、publication 与真实收敛，并复用唯一实际资源预算和可取消背压（active，自动恢复与轮次切换由 ADR-0329 部分替代；部分替代 lake publication ADR-0110、后端自注册 ADR-0111、ADR-0133/0161/0171；不承诺永久阻塞隔离；架构已实施，验证范围、失败处置与验收资格独立核对；FE 发起的 BE attempt 的决定 owner 由 ADR-0230 部分替代；异步逻辑 actor 与分散授权的妥协由 ADR-0237 部分替代；显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，原 publication 与实际退出规则保留。无表锚 CTAS 扫描由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）（ADR-0335 部分替代，保留单一执行作者与发布职责）（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，失败结算不再等待已分离工作，保留就绪与累计效果）
- [ADR-0191](ADR-0191-frozen-fold-facts-and-shared-compiled-evaluation.md) — 折叠为何保留真实 binding、共享转换与 typed 失败，兼容材料为何只保留真实 owner（active；COW 专属声明、物化与赋值接缝由 ADR-0233 部分替代；专用折叠请求、FE 投影与单节点入口由 ADR-0242 部分替代）
- ADR-0020 — DELETE/equality-delete application flow 为何由 frontend 拥有、core 只保留过渡性 typed engine port（active）
- ADR-0021 — FE 的 INSERT 为何只支持 Iceberg，并与 external StarRocks connector 隔离（superseded by ADR-0464）
- [ADR-0110](ADR-0110-lake-publication-crash-only-contract.md) — lake publication 为何采用 crash-only outcome、target OCC 与年龄窗 GC（active；本地期限推导外部效果上界及无条件年龄窗回收由 ADR-0198 部分替代，显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，target OCC、autocommit 与无持久接管规则保留；ADD FILES 候选复核由 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 部分替代。CTAS 私有暂存与无表锚扫描、统一发布期限由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 部分替代）
- ADR-0033 — UPDATE/MERGE 为何由 frontend 拥有 application lifecycle、core 保留 opaque mutation reverse port（active）

#### 历史

- [ADR-0230](ADR-0230-frontend-attempt-decisions-and-transport-custody.md) — FE 原发送代次与联合准入（superseded → ADR-0335，[ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 替换共用宿主并沿用裁决 3 的接收次序）

- ADR-0063 — Copy-on-Write row mutation 的match与rewrite读源为何由Provider按exact base签发（superseded → ADR-0233）
- ADR-0045 — change-stream 为何由 SQL 绑定 layout、Iceberg Connector 拥有 provider binding，DML/MV 只共享该 binding（superseded → ADR-0049）
- ADR-0062 — Copy-on-Write row mutation 的读源为何由 Provider 按 cohort 冻结并以中立 recipe 签发（superseded → ADR-0063）
- ADR-0032 — Frontend CTAS 为何使用 provider-owned staged publication，而不对可见表做破坏性补偿（superseded → ADR-0110；Hadoop CTAS 说明由 ADR-0303 退役）
- ADR-0046 — ADD FILES 为何以 provider canonical source scope 保护 frontend durable ownership（superseded → ADR-0110）
- ADR-0054 — Frontend DML 为何使用 operation-scoped StateStore authority、且不把它宣称为 external commit fencing（superseded → ADR-0110）
- ADR-0068 — 分布式 DML 的 external write fence 为何做成 catalog 原子条件更新里的线性化点（superseded → ADR-0110）
- ADR-0070 — CTAS takeover 为何使用 catalog-native absent-target fence，并对未广告能力的 catalog 提前拒绝（superseded → ADR-0110）

### frontend-mv

- [ADR-0451](ADR-0451-publish-materialized-view-inputs-by-occurrence.md) — 物化视图按引用位置选择来源，按展开路径授权，按表发布单快照并重开（active）
- [ADR-0430](ADR-0430-choose-materialized-view-refreshes-from-current-inputs.md) — 按当前输入决定全量、追加、状态接续和结果复用，区分点名宽限和透明改写（active） 读取选择与发布边界见 ADR-0451。
- [ADR-0428](ADR-0428-resolve-upstream-materialized-views-from-state-bindings.md) — 如何从状态绑定核验公开视图 UUID 和存储身份（active，部分替代 ADR-0232 第 7 条） 读取选择与发布边界见 ADR-0451。
- [ADR-0424](ADR-0424-share-cost-evidence-within-one-refresh-comparison.md) — 同一次刷新比较中，如何复用历史准备与统计并保留各候选自己的成本依据（active）
- [ADR-0423](ADR-0423-compare-iceberg-endpoints-once-and-recheck-frozen-descriptors.md) — Iceberg 如何按依赖次序比较两个端点，复核冻结描述并按需切分差异（active，部分替代 ADR-0207、ADR-0271 及 Iceberg 版 ADR-0406 的刷新读取条款）
- [ADR-0410](ADR-0410-evaluate-materialized-view-freshness-and-aggregate-recovery-against-source-bindings.md) — 来源绑定变化后，如何判断物化视图的新鲜度、宽限和聚合状态的复用范围（active，部分替代 ADR-0267、ADR-0346 的刷新错误分类）


领域哲学：MV 领域拥有 D/L/P/C 的持久语义；provider 拥有准确物理事实、附着与提交。Frontend 拥有当前 MV refresh attempt 的准入、效果结算、query orchestration 与用户结果；进程内改写索引只提供候选，使用时回湖核验。commit truth 使用 typed provider evidence，不从错误文本猜测，也不通过双 journal 或 aggregate facade 掩盖 owner。

- [ADR-0411](ADR-0411-maintain-owned-iceberg-storage-through-the-public-materialized-view.md) — 如何通过公开物化视图授权、确认存储归属并逐表执行 Iceberg 维护（active）
- [ADR-0421](ADR-0421-expire-owned-iceberg-snapshots-after-refresh.md) — 刷新后如何选择原物理表、按批量过期快照并在原语句中核实与回收（active）
- [ADR-0420](ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md) — 行过滤和列掩码在哪一层求值，受影响的物化结果何时能复用（active，部分替代 ADR-0398 裁决 6）
- [ADR-0407](ADR-0407-authorize-materialized-view-refreshes-as-the-caller.md) — 刷新物化视图从谁的权限开始，经过嵌套视图时检查到哪一层（active，部分替代 ADR-0398）
- [ADR-0398](ADR-0398-compute-materialized-views-as-their-owners.md) — 物化视图如何授权创建、读取、转让、私有表和改写（active，部分替代 ADR-0362 和 ADR-0369，裁决 1 的刷新身份与裁决 2 由 ADR-0407 替代，裁决 6 的候选资格由 ADR-0420 替代）
- [ADR-0374](ADR-0374-keep-sql-completion-independent-of-estimated-batch-bytes.md) — SQL 补全按请求身份和语义校验，MV 在核验后按身份去重（active，部分替代 ADR-0338 第 4 条）
- [ADR-0344](ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md) — FE 按实际覆盖重建改写候选，同代并发更新按名优先（active，部分替代 ADR-0338）
- [ADR-0338](ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md) — FE 按来源反查并回湖核验 MV，角色启动移除本地库（active，部分替代 ADR-0294、0122、0143）。后台发现和重启后的冷索引窗口由 ADR-0344 补充裁决。答复空间规则由 ADR-0374 取代，公开名上限和资格核验保留
- [ADR-0333](ADR-0333-verify-materialized-view-refreshes-within-the-statement.md) — 刷新按语句核验实际撤回，区分 T 的维护与 S 的发布，按湖上条件竞争并有序重读（active，部分替代 ADR-0278、ADR-0282、ADR-0290） ADR-0430 保留原语句核验，调整跳过刷新前的决策顺序。
- [ADR-0326](ADR-0326-mv-source-counts-follow-the-record-format.md) — 物化视图的来源数量按实际记录格式核验，当前绑定和聚合端点无旧发布计数字段（active，部分替代 ADR-0224 裁决 1）
- [ADR-0282](ADR-0282-materialized-view-mutations-use-lake-evidence.md) — 物化视图按名取得湖上对象、固定读取版本，保留原请求证据与条件发布（active，部分由 ADR-0333 替代） ADR-0430 保留条件发布，调整关闭增量的执行顺序。
- [ADR-0290](ADR-0290-aggregate-mv-state-precedes-result-publication.md) — 聚合 MV 的私有状态布局、先 T 后 S 发布和基于实际状态的接续（active，部分由 ADR-0333 替代） ADR-0430 保留状态先提交的顺序，补充暂停与恢复。
- [ADR-0278](ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md) — 按可见元组维护非聚合 MV，冻结精确源窗口并核验实际撤回（active，第 6 条的同句重算由 ADR-0329 替代，跨语句重放等由 ADR-0333 替代）
- [ADR-0271](ADR-0271-iceberg-change-window-facts-and-complete-enumeration.md) — Iceberg 源窗口怎样冻结增量能力、净零依据、负权重与差集体量，并由自然末批证明完整枚举（active，部分替代 ADR-0207 的准备投影词汇与空 Delta 称呼，非聚合选路见 ADR-0278，分区提示预算见 ADR-0380，配对与切分见 ADR-0423，计数和完整消费要求保留）
- [ADR-0268](ADR-0268-iceberg-mv-converges-from-the-original-commit.md) — Iceberg MV 如何以每轮 main CAS 发布、以原派发证据结算未知结果并保留精确清理与管理保护（active；部分替代 ADR-0180 第 4 条；非聚合跨进程接续妥协由 ADR-0278 部分替代） 读取选择与发布边界见 ADR-0451。
- [ADR-0267](ADR-0267-mv-publishes-bound-source-and-storage-facts.md) — MV 如何沿原语句捕获结构化源事实、用真实存储映射解释发布并在绑定变化时重建（active；新非聚合解释键与分支存储角色由 ADR-0278 部分替代，刷新分析错误见 ADR-0410）
- [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) — MV 文档建表如何直接暂存于最终位置，全量刷新与重分区如何原子发布 delete、append 与文档（active；第 6 条的全量 delete 阶段证据见 ADR-0268） 读取选择与发布边界见 ADR-0451。
- [ADR-0232](ADR-0232-statement-owned-maintenance-statistics-and-state-surfaces.md) — 维护与统计为何归原语句执行，取消为何保留原 Source 至真实退出，状态为何分别由统计、MV 系统关系与管理 API 提供（active；部分替代 ADR-0169/0111/0226，GC Accelerator 由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，Catalog 准入与三态 publication 保留，上游列读取条件与 NULL 规则见 ADR-0428）
- [ADR-0226](ADR-0226-engine-metadata-through-typed-system-relations.md) — 引擎元数据为何通过原语句的类型化批快照进入独立系统关系，名称、只读、Provider与真实退出为何各守原所有者（active；旧 SHOW 保留条款由 ADR-0232 部分替代，类型化系统关系与真实退出保留，验证范围独立核对）
- [ADR-0224](ADR-0224-mv-document-capacity-comes-from-real-boundaries.md) — MV 文档为何不自设容量额度、读方为何覆盖写方、REST 为何按期望值核验并把 413 归为确定拒绝（active；部分替代 ADR-0180 的额度与首条重评条件，以及 REST 会话版 ADR-0175 的属性保留量与拒绝集；原存放、身份、生命周期、认证与路由保留；薄清单条目/名字/token固定界由 ADR-0227 部分替代，其余文档边界保留，旧 P 的 u16 来源数例证由 ADR-0326 替代）
- [ADR-0223](ADR-0223-result-content-identity-and-deterministic-fingerprints.md) — 内容身份为何逐列显式选择、NaN 规范化与首次接纳代表为何分开、确定指纹为何只作证据并由原 owner 判定适用资格（active；补充 ADR-0205，限当前准入支持面）
- [ADR-0219](ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md) — Iceberg lineage 为何只认格式版本、MV为何观察所选快照范围、重复匹配为何按物理行与子句判重并由规划声明Trino错误（active；部分替代ADR-0055的属性准入历史，Provider策略与SQL谓词所有权保留） ADR-0430 保留写入与重复匹配规则，MV 维护按算法检查行谱系。 ADR-0453 替代写入版本和旧文件序列号规则，保留判重。 ADR-0458 将动作码改为子句序号。
- [ADR-0207](ADR-0207-single-prepared-change-window-and-frozen-source-endpoints.md) — 增量刷新为何每 attempt 只准备一次 typed 窗口、允许源越过冻结 To，并在执行期重新观察对象与端点（active。准备投影与空 Delta 词汇由 ADR-0271 部分替代。混合窗口错误顺序与已准备 Delta 的重复发现由 ADR-0423 替代。单次准备、冻结端点及真实执行观察继续有效）
- [ADR-0110](ADR-0110-lake-publication-crash-only-contract.md) — lake publication 为何采用 crash-only outcome、target OCC 与年龄窗 GC（active；本地期限推导外部效果上界及无条件年龄窗回收由 ADR-0198 部分替代，显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，target OCC、autocommit 与无持久接管规则保留；ADD FILES 候选复核由 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 部分替代。CTAS 私有暂存与无表锚扫描、统一发布期限由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 部分替代）
- ADR-0086 — MV storage observation 为何以中立 SPI facts 连接 provider 与 Frontend durable contracts（active）
- [ADR-0305](ADR-0305-iceberg-mv-publication-and-query-freshness.md) — Iceberg MV 的成对发布、快照证据、查询新鲜度及刷新计数（active） ADR-0430 保留发布配对和计数，调整宽限与新鲜度。 读取选择与发布边界见 ADR-0451。
- [ADR-0294](ADR-0294-iceberg-materialized-views-bind-public-definitions-to-private-storage.md) — Iceberg MV 的公开定义、结果与聚合状态、重置代际及精确删除（active，替代 ADR-0154，第 1–3 条的定义摘要与服务资格由 ADR-0305 部分替代） 公开定义和私有对象归属保留，本地投影由 ADR-0338 部分替代。 ADR-0430 保留对象归属和清理，调整状态参与条件。
- [ADR-0154](ADR-0154-mv-documents-are-the-lake-authority.md) — MV 领域文档与准确发布附着为何是湖上权威（superseded → ADR-0294）
- [ADR-0180](ADR-0180-inline-keyed-documents-and-snapshot-records.md) — 应用文档为何按完整语义内联寻址、槽变更推进 main，且快照记录与生命周期回收分工（active；部分替代 ADR-0154、ADR-0171；裁决 1 的额度与首条重评条件由 ADR-0224 部分替代，MV 槽变更的确定竞争重试由 ADR-0268 部分替代第 4 条，第 6 条及其余内联规则保留）

#### 历史

- ADR-0019 — INSERT application flow 为何由 frontend 拥有、core 只保留过渡性 typed engine port（superseded by ADR-0021）
- ADR-0036 — MV refresh 为什么由Frontend拥有 lifecycle，并以 provider-neutral committed version 保持receipt隔离（superseded → ADR-0110）
- ADR-0037 — 历史 MV refresh 为什么只能跨 incarnation 做 lake inspection 与 guarded cleanup（superseded → ADR-0110）
- ADR-0064 — MV publication 为何需要 lake 上专用的 fence ref，并在推进 main 的同一 commit 中做四方 exact 比较（superseded → ADR-0110）
- ADR-0038 — Frontend 为何拥有 MV background worker lifecycle 与 per-target activity gate（superseded → ADR-0112）
- ADR-0096 — MV refresh 所有权为何按 target 上锁、且必须在每个事务内校验（superseded → ADR-0112）
- ADR-0075 — ledger 丢失后 MV attempt 为何以 lake-first 有界发现 + 保守分类收敛，而非按时间/ID 猜 winner（superseded → ADR-0112）
- ADR-0109 — MV lake descriptor 为何是 desired semantics 的重建 authority，StateStore definition 仅为可重建 projection（superseded → ADR-0112）
- ADR-0112 — MV 运行态为何只属于当前进程、StateStore 为何只保留 lake-source Accelerator（superseded → ADR-0154）

### table-maintenance

领域哲学：Frontend host 拥有表维护生命周期与执行入口，Connector 保留 catalog、snapshot、file 与 commit 等外部事实。维护与统计由原语句执行。显式孤儿扫描由原 Provider 按准确对象、保留期、完整有效引用授权。必要 finalize、可延后维护、已确认的部分删除与原 Source 的实际退出分别取证。

- [ADR-0411](ADR-0411-maintain-owned-iceberg-storage-through-the-public-materialized-view.md) — 如何通过公开物化视图授权、确认存储归属并逐表执行 Iceberg 维护（active）
- [ADR-0421](ADR-0421-expire-owned-iceberg-snapshots-after-refresh.md) — 刷新后如何选择原物理表、按批量过期快照并在原语句中核实与回收（active）
- [ADR-0408](ADR-0408-reclaim-expired-iceberg-files-by-physical-reference.md) — Iceberg 过期后怎样按物理引用保护文件，在原语句期限内逐批授权删除（active，部分取代 ADR-0179 第 4、7 条）
- [ADR-0387](ADR-0387-project-iceberg-partitions-once-per-spec-from-writer-semantics.md) — Iceberg 清单、文件与元数据 DELETE 如何共用一份按写入语义换算的分区投影，整文件命中为何由反面证明（active，补充 ADR-0260、ADR-0298 与 ADR-0348）
- [ADR-0321](ADR-0321-use-catalog-commit-conditions-for-iceberg-refs.md) — Iceberg ref 单次发布、expire 逐轮提交条件与丢失 ref 的回收审计（active，取代 ADR-0179 第 6 条的本地表级协调与 ADR-0317 第 2 条的 Iceberg 待迁出项）
- [ADR-0282](ADR-0282-materialized-view-mutations-use-lake-evidence.md) — 物化视图按名取得湖上对象、固定读取版本，保留原请求证据与条件发布（active，部分由 ADR-0333 替代） ADR-0430 保留条件发布，调整关闭增量的执行顺序。
- [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) — CTAS 无表锚扫描为何退役，原操作的准确清理、显式维护和 Unknown 保护如何分工（active）
- [ADR-0260](ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md) — Iceberg 元数据 DELETE 如何在原读观察证明完全吸收，并按当轮最新文件与获胜快照解释原字段和计数（active；部分替代 ADR-0251）
- [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) — Iceberg OPTIMIZE 与主分支 TRUNCATE 为何按各自协议在当轮基准验证，如何原子保护输出规范、保留统计来源并由 Provider 撰写提交失败（active；一般过滤删除由 ADR-0260 细化，TRUNCATE 和重试规则保留）
- [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) — Iceberg 元数据维护为何由原语句和准确表对象授权，如何保留 Trino 结果形状、完整有效文件集合与已确认删除事实（active；部分替代 ADR-0110/0198 的显式扫描和自有 ref 条款，以及 ADR-0111/0114/0232 的首次观察状态。内建无表锚 CTAS 扫描由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）
- [ADR-0232](ADR-0232-statement-owned-maintenance-statistics-and-state-surfaces.md) — 维护与统计为何归原语句执行，取消为何保留原 Source 至真实退出，状态为何分别由统计、MV 系统关系与管理 API 提供（active；部分替代 ADR-0169/0111/0226，GC Accelerator 由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，Catalog 准入与三态 publication 保留，上游列读取条件与 NULL 规则见 ADR-0428）
- [ADR-0198](ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) — 各分布式意图为何共用逻辑执行 owner，分离计算就绪、累计效果、publication 与真实收敛，并复用唯一实际资源预算和可取消背压（active，自动恢复与轮次切换由 ADR-0329 部分替代；部分替代 lake publication ADR-0110、后端自注册 ADR-0111、ADR-0133/0161/0171；不承诺永久阻塞隔离；架构已实施，验证范围、失败处置与验收资格独立核对；FE 发起的 BE attempt 的决定 owner 由 ADR-0230 部分替代；异步逻辑 actor 与分散授权的妥协由 ADR-0237 部分替代；显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，原 publication 与实际退出规则保留。无表锚 CTAS 扫描由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 退役）（ADR-0335 部分替代，保留单一执行作者与发布职责）（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，失败结算不再等待已分离工作，保留就绪与累计效果）
- [ADR-0179](ADR-0179-iceberg-publication-lifecycle-and-evidence.md) — Iceberg 发布为何由冻结请求、唯一 journal 与独立证据期限拥有，正面核查为何只追加准确归属与收尾事实（active；部分替代 ADR-0118/0171 的 Transaction 与 late carrier、ADR-0175 的会话/生命周期、ADR-0174 的 P2/U4 退出路由；保留认证/路由及 IRU-6b/6c 边界；永久依赖图守卫由 ADR-0190 部分替代，本地表级协调由 ADR-0321 退役，回收期限和文件保护由 ADR-0408 更新，其余发布生命周期裁决保留）
- ADR-0083 — 表维护 execution port 为何必须随 query assembly 归 Frontend，不能以 Core cohort bridge 留存（active）
- [ADR-0110](ADR-0110-lake-publication-crash-only-contract.md) — lake publication 为何采用 crash-only outcome、target OCC 与年龄窗 GC（active；本地期限推导外部效果上界及无条件年龄窗回收由 ADR-0198 部分替代，显式孤儿扫描与自有 ref 回收由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，target OCC、autocommit 与无持久接管规则保留；ADD FILES 候选复核由 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 部分替代。CTAS 私有暂存与无表锚扫描、统一发布期限由 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 部分替代）
- [ADR-0111](ADR-0111-frontend-process-runtime-jobs-and-gc-observation-accelerator.md) — GC first-observation 为何是可重建 Accelerator，且湖上 publication 不允许跨重启作业接管（active；job 保留与取消条款由 ADR-0232 部分替代；GC first-observation 由 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 部分替代，crash-only publication 与表级活动闸门保留）
- [ADR-0177](ADR-0177-attempt-local-maintenance-inputs-and-single-rewrite-plan.md) — 维护输入为何只驻留当前尝试，且重写读取、writer 与提交为何共用同一份冻结计划（active；部分替代 ADR-0028；由 [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) 部分替代 OPTIMIZE 的会话开启 ref 核对、固定头提交政策及退役的 DV 读载体，单一冻结选择与进程内生命周期保留）
- ADR-0057 — MV 维护事实为何按「是否需要 provider runtime IO」切成观测口投影与 SPI capability 两条通道（active）

#### 历史

- [ADR-0230](ADR-0230-frontend-attempt-decisions-and-transport-custody.md) — FE 原发送代次与联合准入（superseded → ADR-0335，[ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 替换共用宿主并沿用裁决 3 的接收次序）

- [ADR-0196](ADR-0196-hadoop-test-catalog-complete-version-installation.md) — Hadoop catalog 曾使用完整不替换安装与只读版本发现（superseded → ADR-0303）
- ADR-0009 — 表维护为何由 frontend 拥有 application/lifecycle，并通过 core domain port 调用 connector truth（superseded → ADR-0083）
- ADR-0035 — Connector orphan cleanup 为何使用 immutable manifest、逐 batch receipt 与 reconcile-only unknown（superseded → ADR-0110）
- ADR-0065 — 同一张表的维护为何以单个 per-table lease attempt 为唯一派发权威、并在同事务内校验 fence（superseded → ADR-0111）
- ADR-0067 — 收敛已死 generation 的维护为何是独立 provider capability，而不是放宽 exact-generation reconcile（superseded → ADR-0111）

### memory-governance

- [ADR-0446](ADR-0446-apply-current-worker-memory-at-statement-admission.md) — 如何按连续成员替换查询余额并保持低内存仲裁独立（active，部分替代 ADR-0422 的内存及导出限制）
- [ADR-0434](ADR-0434-split-oversized-exchange-batches-before-encoding.md) — 编码 Exchange 批次的临时内存为何随切批目标而不随输入大小增长（active，部分替代 ADR-0363 第 1 条的切分时机）
- [ADR-0409](ADR-0409-control-memory-tests-at-original-work-boundaries.md) — 内存压力测试如何控制原工作并区分日常仲裁与物理回收（active）
- [ADR-0380](ADR-0380-keep-mutation-plans-in-the-statement-and-share-writer-preparation.md) — 语句持有变更计划和提交证据，Task 共享写入准备，按实际消息和内存处理载荷（active，部分替代 ADR-0024、ADR-0156、ADR-0271）
- [ADR-0373](ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md) — Worker 如何用进程预留覆盖 Task 控制元数据，池外开销怎样影响有效容量（active，仅替代 ADR-0315 的控制记录内存归属）
- [ADR-0370](ADR-0370-batch-operator-output-under-finite-demand.md) — 局部算子如何按有限需求交付、在复制前选段并保持原错误与范围交接（active，部分替代 ADR-0313 规则 9 的前缀交付）
- [ADR-0366](ADR-0366-settle-retained-storage-from-public-capacities.md) — 资源估计为何只用公开请求，交付时如何结算留存差额，依赖身份由谁管理（active，部分替代 ADR-0342、ADR-0190、ADR-0170）
- [ADR-0365](ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md) — 本地交换、远端输出和 Root 如何按留存字节暂停新输入，确认和池恢复各自唤醒什么工作（active）（Root 编码与续写由 ADR-0393 更新）

- [ADR-0347](ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md) — Iceberg 等值索引为何按扫描共享，FE 怎样依据 BE 节点进展交付大型 split（active，部分替代 ADR-0156、0164、0227、0315。第 6 条的窗口与等待由 [ADR-0390](ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md) 部分替代，保留 64 MiB、软阈值与回执单独结算）
- [ADR-0367](ADR-0367-resume-operator-growth-and-retain-shared-build-memory.md) — 算子怎样在换表、状态新块和建表阶段恢复同一笔增长，以及共享表怎样保留记账归属（active，补充 ADR-0205、0212、0318、0337、0339、0341 和 0345）
- [ADR-0345](ADR-0345-park-growing-tasks-and-protect-the-worker-process.md) — Worker 如何暂停仍在增长的 Task、按活跃页校正容量并在回收后保护进程（active，部分替代 ADR-0163 的 Linux 符号前缀与 Worker 采样方式）

- [ADR-0350](ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md) — 如何随首次创建建立参与，按订阅判断失联，分别确认封闭、实际停止和诊断信息（active，部分替代 ADR-0161、0211、0227、0315、0328 的控制发送规则和 0335。第 7 条的默认 60 秒窗口也用于 FE 状态订阅，见 [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md)。长订阅的连接数与保活时长见 [ADR-0383](ADR-0383-keep-status-subscriptions-on-fixed-connections.md)。正常 Release 的 Root 读取条件由 [ADR-0396](ADR-0396-retry-root-reads-and-succeed-after-delivering-end.md) 更新。诊断信息的读取与期限见 [ADR-0401](ADR-0401-collect-final-statistics-in-one-job-per-execution.md)。第 7 条的重放保留期改由请求携带，公开明细单独计时，见 [ADR-0471](ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md)）
- [ADR-0339](ADR-0339-name-memory-contexts-by-lifetime.md) — 如何从类型名区分长期记账、线程绑定、被动观测、算子实例和单次增长（active，补充 ADR-0297）
- [ADR-0337](ADR-0337-account-query-growth-before-allocation.md) — 查询增长先记账、真实分配抵扣、算子峰值和独立的传输窗口（active，部分替代 ADR-0318、ADR-0197 和 Exchange ADR-0311）（缓冲容量规则见 ADR-0365）
- [ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md) — 语句如何只排队一次、何时取尽并归还许可，以及实际资源如何独立退出（active，普通分派许可与队列由 ADR-0350 部分替代，保留语句许可结算和资源背压，取代 ADR-0230）（保留排队与结算，首次领取及取消授权见 ADR-0362）（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新准入和结果的观察来源，保留单次授予及结算条件。单一全局组仅适用于默认模式，见 ADR-0422）
- [ADR-0328](ADR-0328-isolate-frontend-control-sends-and-observation-connections.md) — FE 收尾和观察发送为何退出逐次联合准入，如何隔离订阅与短读，并按参与历史处理本地拒绝（active，长连接数量和票据路径由 ADR-0350 部分替代，保留控制与短观察隔离，部分替代 ADR-0227 规则 6 和 ADR-0230 的 FE 控制预付条款）（ADR-0335 部分替代，保留控制推进和长短连接隔离）
- [ADR-0318](ADR-0318-account-worker-memory-by-trino-query-hierarchy.md) — Worker 按节点池、QueryId 和 Task 汇总内存，首因沿本次尝试登记，晚释沿原输出或节点残留退款。原分配格式、物理观测、driver 时间片和执行词汇的其余约定保留。（预付与首因发布让出由 ADR-0337 替代，保留查询层级及残留）
- [ADR-0336](ADR-0336-worker-file-cache-budget-and-ownership.md) — Worker 如何单独预留文件缓存预算，按服务分配精确范围，并区分索引逐出与读者释放（active，共享范围与预算由 ADR-0460 替代，保留扫描内解释边界）。
- [ADR-0341](ADR-0341-arbitrate-cluster-memory-on-the-original-query.md) — 协调者按当前 Worker 池余额先处理集群越限，再沿原语句选择压力目标并等待释放（active）

- [ADR-0298](ADR-0298-bind-trino-session-properties-to-role-and-query-owners.md) — BE 如何按本机逻辑 QueryId 共享上限，并保留原 Work 的内存责任（active，部分替代查询内存 ADR-0282）


领域哲学：每个 Worker 维护一个节点池。Task 和具名子级沿原 QueryId 实时汇总；分配钩子只记录事实，原安全点交付可恢复的超限失败。预付、实物、共享持有、节点残留和物理压力各有原作者。执行与退出责任沿 `runtime-role` 的原 scope、授权与取消路径。

- [ADR-0307](ADR-0307-memory-waits-follow-original-work-and-step-boundaries.md) — 原 Work 的内存等待如何退出作用域、定向唤醒和保留源头排空（active，部分替代 ADR-0239 的 Execution 标量出资；按步检查和结清页见 [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)）
- [ADR-0282](ADR-0282-be-query-memory-is-decided-by-the-original-work.md) — 同 BE 的一个查询尝试如何统一检查原资金承诺与普通发布，保管首因并在末次释放结清（active）
- [ADR-0278](ADR-0278-query-memory-follows-original-execution-ownership.md) — 查询归属沿原工作入口传播，真实执行退出后交接残留与退休账户（active）
- [ADR-0277](ADR-0277-third-party-encoding-buffers-use-transport-headroom.md) — 随查询数据变化的第三方编码缓冲归传输服务和 H，Root 的结构请求字节由原位置与尺寸推导（active，承接 ADR-0170 与 ADR-0148）（缓冲容量规则见 ADR-0365）
- [ADR-0276](ADR-0276-plan-freezing-uses-frontend-planning-memory.md) — FE 静态片段冻结的规划侧内存归属、可失败整段编码分配和最后字节别名观测（active）
- [ADR-0227](ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md) — 元数据列举与任务传输为何使用真实容量边界，组批为何只作目标，回复布局如何独立于组批（active，组批目标和排队报价由 ADR-0350 部分替代，保留真实方法边界和解码保护；部分替代 Task创建版0158、0170、0196、HMS版0216与0224的准确固定额度条款，其余规则保留，FE 控制回复的预报价由 ADR-0328 部分替代，普通布局保留）（ADR-0335 部分替代，保留完整列举与方法尺寸）（assignment 字节门由 ADR-0347 取消，方法上限保留）（缓冲容量规则见 ADR-0365）
- [ADR-0216](ADR-0216-execution-vocabulary-participation-task-and-handles.md) — 执行词汇为何把协议记录叫 Participation、协议实例叫 Task，并且只把会到期的授予叫 Lease（active，协议记录改称 NodeExecution，见 ADR-0352，保留 Task 与句柄规则及 ADR-0318 的内存裁决）（[ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 更新工作凭证与远端跟踪用语，保留 Task、句柄和消费义务规则）
- ADR-0148 — 为何采用唯一的非等待进程容量权威（active；旧余额、Arrow charge 与仲裁框架由 ADR-0166 替换，观察责任保留；全局 allocator 归属由 ADR-0167 部分替换）
- ADR-0167 — 尺寸分段归属为何用尾部身份与计数/槽 pin 保活，并分开来源、当前责任与资金授权（active；观测 owner 由 ADR-0197 部分替代；普通交付与混合 resize 的尾部由 ADR-0282 扩展）
- [ADR-0197](ADR-0197-observation-owner-shards-and-coverage-shadow.md) — 观测 owner 为何整组发布分片、在覆盖不可用时遮蔽外层，并隔离资金记录容量（active；部分替代 ADR-0167 规则 1、3、5、10；已治理 Work 的发布拒绝和覆盖前置条件见 ADR-0282）（查询区命名与配比依据由 ADR-0337 更新，保留观测隔离和遮蔽）
- [ADR-0162](ADR-0162-in-memory-query-execution-boundary.md) — 查询中间计算状态为何保持内存内，保留内存执行与回收边界（active，交换容量规则见 ADR-0365，全局排序的分摊见 ADR-0472）
- ADR-0156 — Connector FE 操作控制为何不授予容量，以及 BE 为何只接受准入后的真实资源（active；不改变 ADR-0148 的 BE 容量权威）（读取载荷尺寸由 ADR-0347 更新，操作控制和准入后绑定保留）（部分由 ADR-0380 更新）
- ADR-0163 — 进程为何由构建期选定的 jemalloc 分配，并从本进程的 cgroup 路径得知内存上限与用量（active；物理 allocator/cgroup 合同保留，外层归属由 ADR-0167 部分替换，Linux 前缀和 Worker 采样方式由 ADR-0345 更新，保留 cgroup 边界及物理诊断）
- ADR-0170 — 为何只用公开配置、库外准入与测量约束第三方库内部，而不为资源计量 vendor/fork 第三方 crate（active；patch allowlist 与 Iceberg vendor 基线/锚点由 ADR-0174 部分替代，Paimon 暂停期间的 allowlist 由 ADR-0204 部分替代，ADR-0483 增加 Paimon 与 Mosaic 两包兼容例外，其余规则保留；列表页/名字/token固定界与OpenDAL列表16MiB拒绝由 ADR-0227 部分替代，公开API与真实退出规则保留）（ADR-0335 部分替代，保留第三方库公开配置边界，第 8 条的私有尺寸计价由 ADR-0366 替代）

#### 历史

- ADR-0166 — 分层资金与稳定分配来源（superseded → ADR-0167）
- ADR-0160 — Arrow 留存谱系与 Reservation 共享叶子（superseded → ADR-0166）

### crate-boundary

- [ADR-0483](ADR-0483-bound-paimon-reader-dependency-patches.md) — Paimon 如何限定两个 Rust 依赖补丁、保持宿主传输策略并按包退出（active，部分替代 ADR-0204 和 ADR-0170，保留授权与分布式验收要求）

- [ADR-0445](ADR-0445-align-orc-reader-dependencies.md) — ORC 读者为何暂用只调整依赖声明的发行源码，何时回到正式包（active，部分替代 ADR-0204 的 ORC 恢复条件）

- [ADR-0429](ADR-0429-freeze-static-plans-before-placing-tasks.md) — 语句准备为何只能经计划编码库间接依赖静态协议（active，部分替代 ADR-0144 第 3 条）
- [ADR-0417](ADR-0417-separate-coordination-from-statements-and-worker-execution.md) — 语句、执行协调、Worker 与执行宿主的依赖方向（active，部分替代 ADR-0144）
- [ADR-0366](ADR-0366-settle-retained-storage-from-public-capacities.md) — 资源估计为何只用公开请求，交付时如何结算留存差额，依赖身份由谁管理（active，部分替代 ADR-0342、ADR-0190、ADR-0170）
- [ADR-0343](ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md) — FE 如何脱离通用存储并从湖上恢复 MV（active，开发目录的发布顺序见 ADR-0412）
- [ADR-0237](ADR-0237-pure-logical-execution-and-original-host-custody.md) — 逻辑执行与 attempt 为何由两个纯核心决定，如何区分结果交付和实际退出（active，[ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 替代裁决 5 至 9 的 FE 宿主机制，保留纯决定和交付责任。替换轮次的决定和宿主职责由 ADR-0329 部分替代；部分替代 ADR-0198 的异步逻辑 actor 妥协及 ADR-0230 的桥，其余业务、协议与原传输规则保留）（ADR-0335 部分替代，保留纯决定与原宿主职责）（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，允许移交 FE 本地清理，保留纯决定与原工作凭证）
- [ADR-0242](ADR-0242-constant-folding-compiles-expression-units.md) — 常量折叠为何逐节点使用同一表达式单元、缓存结果并在规划期保留原失败语义，标量调用事实为何归表达式层（active；部分替代 ADR-0100、折叠 ADR-0191 与 ADR-0238，承接求值器 ADR-0239 的单节点入口退役条件；取负按 ADR-0244 进入普通调用折叠范围）
- [ADR-0239](ADR-0239-expression-evaluation-and-host-admission.md) — 表达式层为何共用编译与求值，如何由求值器撰写唯一调用协议并由宿主提供准入与保管（active；已接入生产路径，部分替代 ADR-0238 中求值器暂留 Execution 的安排；单节点折叠的退役条件由 ADR-0242 承接）
- [ADR-0238](ADR-0238-self-contained-expression-units-and-explicit-environments.md) — 表达式为何按自包含单元携带端口、根与调用事实，并把共享环境、关系调用和纯编译留在准确 owner（active；节点、wire 27 和编译路径已接入，求值器暂留 Execution 由 ADR-0239 部分替代，标量调用撰写所有权由 ADR-0242 部分替代）
- [ADR-0229](ADR-0229-rust-test-placement-dependency-direction-and-fixture-ownership.md) — Rust 测试为何按断言 owner 放置、为何先找公开边界、测试依赖为何只向显式登记的输入契约生产者放宽、无生产边的组合为何进接缝测试 package、测试支持为何按性质暴露，以及 fixture、增长规则与存量随改动迁移（active；沿用 ADR-0056/0069/0140、测试控制 ADR-0175、ADR-0181/0190，不替代其中任何一条）
- [ADR-0224](ADR-0224-mv-document-capacity-comes-from-real-boundaries.md) — MV 文档为何不自设容量额度、读方为何覆盖写方、REST 为何按期望值核验并把 413 归为确定拒绝（active；部分替代 ADR-0180 的额度与首条重评条件，以及 REST 会话版 ADR-0175 的属性保留量与拒绝集；原存放、身份、生命周期、认证与路由保留；薄清单条目/名字/token固定界由 ADR-0227 部分替代，其余文档边界保留，旧 P 的 u16 来源数例证由 ADR-0326 替代）
- [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) — 语句准入、终页交付和实际作业各由谁收尾，如何在同一期限内排空（active）
- [ADR-0487](ADR-0487-read-iceberg-hms-pointers-under-the-original-request.md) — Iceberg 如何经共享 HMS 客户端判型并沿原请求打开元数据（active）
- [ADR-0216](ADR-0216-hms-uses-upstream-catalog-with-read-fallbacks.md) — HMS 读取的历史限制（由 ADR-0487 替代）
- [ADR-0215](ADR-0215-released-iceberg-package-provenance.md) — Iceberg 正式发布为何以 registry 原包为来源、无分歧包退出 vendor，并分离发布与验证 lock（active；部分替代 ADR-0174 来源、macro 保留与四 path 妥协；HMS 继续 vendor 的部分由 ADR-0216 部分替代，core 的保留规则仍有效）

领域哲学：crate 结构表达依赖事实，编译器拒绝未声明的 crate 使用；哪些边可以新增、optional/feature/target 与传递能力是否符合 owner 边界，由 review 判断。CI 保留供应链与通用 lint，不增加依赖边界、源码形状或产品前提检查。迁移期临时检查随迁移完成一并删除。

- [ADR-0240](ADR-0240-advisory-discovery-is-a-manual-local-check.md) — 公告发现为何只由维护者在本地检查、不进入 PR、准入或任何验证层（active）
- [ADR-0204](ADR-0204-upstream-iceberg-backports-and-provider-suspension.md) — Iceberg 为何仅允许有界的原样上游依赖移植，实验性 Provider 为何保留注册并明确暂停能力（active；ORC 来源与恢复前提由 ADR-0445 替代，Paimon 来源和正式版前提由 ADR-0483 替代，部分替代 ADR-0138/0139/0170/0174，授权读取、唯一 manifest、禁止计量 fork 与同源基线责任保留）
- [ADR-0190](ADR-0190-dependency-direction-by-structure-and-review.md) — 依赖方向为何由 crate 结构与 review 维持、CI 为何保留通用检查，第三方资源预留为何按准入估计理解（active；部分替代 ADR-0140/0150/0168/0179 的具名检查与验收门规则；全局 Clippy 策略由 ADR-0194 替代，资源模型的精确编译器检查由 ADR-0342 替代，依赖治理、库来源检查和准入估计仍有效，暂留的资源构建检查由 ADR-0366 替代）
- [ADR-0194](ADR-0194-strict-clippy-ci-baseline.md) — Clippy 为何只在 CI 阶段严格阻止警告、哪些放宽项与局部例外构成最小基线（active；仅替代 ADR-0190 的全局 Clippy warning-only 现状）
- [ADR-0342](ADR-0342-base-resource-limits-on-public-inputs.md) — 资源限额为何使用公开条目与载荷，实际分配怎样归属原作用域（active，仅替代 ADR-0190 中保留精确编译器检查的决定，编译期依赖来源断言由 ADR-0366 替代）（缓冲容量规则见 ADR-0365）

- [ADR-0179](ADR-0179-iceberg-publication-lifecycle-and-evidence.md) — Iceberg 发布为何由冻结请求、唯一 journal 与独立证据期限拥有，正面核查为何只追加准确归属与收尾事实（active；部分替代 ADR-0118/0171 的 Transaction 与 late carrier、ADR-0175 的会话/生命周期、ADR-0174 的 P2/U4 退出路由；保留认证/路由及 IRU-6b/6c 边界；永久依赖图守卫由 ADR-0190 部分替代，本地表级协调由 ADR-0321 退役，回收期限和文件保护由 ADR-0408 更新，其余发布生命周期裁决保留）
- ADR-0058 — 架构隔离为何由 crate 边界强制，而不用硬编码的 source-shape guard（active）
- [ADR-0184](ADR-0184-native-test-execution-and-process-monitor-ownership.md) — 原生逐测试进程为何与独立 payload monitor、懒建调用租约和封闭材料汇总分工（active；部分替代 ADR-0069 的进程内 reader / Drop 所有权，机械叶子与领域边界保留）
- ADR-0069 — 共享测试机械能力为何使用零产品依赖的独立叶子 crate，而领域断言仍跟随其 owner（active；进程内 reader / Drop 所有权由 ADR-0184 部分替代，机械叶子与领域边界保留）
- ADR-0071 — 分布式测试编排为何由唯一 cluster harness 拥有、SQL runner 只作 frontend adapter（active；其中 SQL runner 独立 workspace/profile 前提由 ADR-0142 替换）
- ADR-0138 — Paimon 0.3.0 为何仅为有界授权读取接缝而维护可追溯 vendor patch（active；暂停期间保留 vendor 的裁决由 ADR-0204 部分替代，恢复时的授权读取边界保留）
- ADR-0128 — Lifecycle canonical engine is private behind typed digest APIs（active）
- ADR-0094 — 空 catalog crate 为何在真实 owner 收敛后删除，而不保留 facade（active）
- ADR-0144 — 应用领域为何沿稳定 owner 接缝物理化，依赖为何指向政策而移动接缝留在模块内（active，FE 执行协调的位置由 ADR-0417 替代，静态计划编码依赖由 ADR-0429 部分替代，保留其他依赖规则）
- ADR-0112 — FE/BE 角色启动、management surface 与 ephemeral backend membership 为何保持同一启动路径（active，公告传输由 ADR-0310 部分替代）
- ADR-0140 — Provider 契约与测试机制的隔离原则（active，StateStore 专属 API 与 testkit 由 ADR-0343 退役，守卫由 ADR-0190 部分替代）
- ADR-0142 — NovaRocks 自有 packages 为何共享一个 Cargo workspace、resolver 与 lock authority（active）
- ADR-0150 — 概率结构为何精确锁定 registry DataSketches 正式版、并以版本无关的升级门管辖后续变化（active；版本/checksum 字面值规则由 ADR-0168 替换；永久图/lockfile 守卫与第 5 道结构性 benchmark 验收门由 ADR-0190 部分替代；精确正式版锁定、最小 feature 由 review 维持，格式所有权与第 1–4 道门保留；第 5 道门按当前阶段政策不作为验收门，恢复性能工作时重评）
- ADR-0168 — CI 依赖守卫为何从 Cargo 权威派生版本与 checksum、同时保护来源身份和封闭依赖面（active；部分替代 ADR-0150；身份与测试权威守卫规则由 ADR-0190 部分替代，版本仅由根 manifest 与 Cargo.lock 表达的规则保留）
- ADR-0170 — 为何只用公开配置、库外准入与测量约束第三方库内部，而不为资源计量 vendor/fork 第三方 crate（active；patch allowlist 与 Iceberg vendor 基线/锚点由 ADR-0174 部分替代，Paimon 暂停期间的 allowlist 由 ADR-0204 部分替代，ADR-0483 增加 Paimon 与 Mosaic 两包兼容例外，其余规则保留；列表页/名字/token固定界与OpenDAL列表16MiB拒绝由 ADR-0227 部分替代，公开API与真实退出规则保留）（ADR-0335 部分替代，保留第三方库公开配置边界，第 8 条的私有尺寸计价由 ADR-0366 替代）
- [ADR-0174](ADR-0174-vendored-iceberg-baseline-and-patch-policy.md) — vendored Iceberg 的基线为何可重建、协议补丁为何由消费 owner 负责退出（active；部分替代 ADR-0170；REST crate 补丁清单、裁决 4 的临时结果收窄与 SDK 认证妥协由 ADR-0175 部分替代，core U2/P8/View API 保留项由 ADR-0176 部分替代，U8 与 Variant 读取暂缓由 ADR-0178 部分替代，P2 退出和 U4 交接由 ADR-0179 部分替代，仅协议分歧限制由 ADR-0204 部分替代以允许有界上游依赖移植，基线可重建与其余 core 补丁的消费方退出仍有效）；正式发布来源、macro 保留与四 path 妥协由 ADR-0215 部分替代；HMS H3/H4 保留行及其删除条件由 ADR-0216 部分替代
- [ADR-0175](ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md) — Iceberg REST 为何每个 generation 只有一份会话、认证头只由角色本地 owner 写、BE 按冻结路由上下文取得，并把 NovaRocks 发出的每个变更请求归为可归属的证据（active；部分替代 ADR-0151 的取得路径含义与 ADR-0174 的 REST 补丁清单、临时结果收窄和 SDK 认证妥协；「core 中只为 REST 服务的补丁仍在」这一妥协由 ADR-0176 部分替代，会话建立、SDK facade、派发后期限与 FE stage 结果投影由 ADR-0179 替代；请求属性保留量与确定拒绝集由 ADR-0224 部分替代，认证、路由、其余状态码与脱敏规则仍有效）
- [ADR-0176](ADR-0176-iceberg-rest-request-vocabulary-and-supported-server-floor.md) — Iceberg REST 请求词汇为何归连接器、`add-schema` 为何不带 `last-column-id`（支持下限为 Iceberg Java 1.9 语义），view 替换为何总是新增带操作身份的版本并以 `-1` 选择、语义校验为何在派发之前（active；部分替代 ADR-0174 的 core U2/P8/View API 保留项与 ADR-0175 的 core REST 补丁妥协）

#### 历史

- [ADR-0218](ADR-0218-work-credentials-and-credentialed-entries.md) — 工作凭证与启动入口（由 [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md) 替代）
- ADR-0122 — SQLite 生产后端和远程实验后端（superseded → ADR-0343）
- [ADR-0200](ADR-0200-advisory-discovery-is-independent-of-admission.md) — 公告发现为何独立于准入、保留真实失败与动态输入追溯，并报告传递 unsound（superseded → ADR-0240）
- ADR-0134 — 概率结构为何精确依赖 registry DataSketches 预发布包、由上游唯一拥有标准格式与集合运算（superseded → ADR-0150）
- ADR-0098 — native DTO 的字段路径与验证错误为何由 Protocol 独占、而不保留 Core family 门面（superseded → ADR-0106）
- ADR-0099 — 聚合 Core 退场后为何按真实 owner 物理切断依赖（superseded → ADR-0108）
- ADR-0106 — Native wire 分层、terminal content identity 与 Backend RF correctness owner（superseded → ADR-0113）
- ADR-0113 — Native wire 为何删除消息自证 digest、只保留跨消息引用与格式边界 fence（superseded → ADR-0126）
- ADR-0126 — Terminal delivery 为何以 participant attempt identity 而非 payload content identity 定位（superseded → ADR-0127）
- ADR-0127 — participant attempt identity 如何围栏 immutable Stage admission（superseded → ADR-0128）
- ADR-0093 — StateStore provider 为何作为 leaf crate、Frontend 直接拥有 consumer runtime（superseded → ADR-0122）

### configuration

- [ADR-0446](ADR-0446-apply-current-worker-memory-at-statement-admission.md) — 文件组内存软线、比例换算和本级统计导出的生效范围（active，部分替代 ADR-0422 的内存及导出限制）
- [ADR-0432](ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md) — 浏览器界面由谁提供，界面登录与 SQL 认证共用什么，查询权限在何时判断（active，补充 ADR-0334、ADR-0357、ADR-0362）
- [ADR-0427](ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md) — 文件组何时换算 CPU 和物理扫描限额，周期与软限怎样影响可用名额（active，部分替代 ADR-0422 的能力限制）
- [ADR-0422](ADR-0422-admit-statements-through-hierarchical-resource-groups.md) — 默认组与文件管理器如何共用准入器，动态组何时挂接与复用（active，更新 ADR-0395、ADR-0418 的部署状态，CPU 与扫描限额见 ADR-0427），内存与导出见 ADR-0446
- [ADR-0418](ADR-0418-keep-resource-group-paths-and-template-bindings-together.md) — 动态组如何按实际分段识别并按原规则逐级取得配置（active，保留路径和绑定，文件启用见 ADR-0422）
- [ADR-0395](ADR-0395-interpret-resource-group-files-as-trino-does.md) — 资源组文件由谁解释、有效值以什么为准，以及与 Trino 484 的差异边界（active，保留解释与诊断，文件启用见 ADR-0422）
- [ADR-0394](ADR-0394-match-java-patterns-within-a-checked-subset.md) — Trino 配置文件里的 Java 正则怎样在 Rust 中保持匹配和捕获一致（active）
- [ADR-0362](ADR-0362-authorize-original-operations-with-role-local-policies.md) — 原语句、元数据和查询控制如何使用可刷新的系统与实例策略（active，部分替代 ADR-0102、0334、0335，保留原取消、认证、登记与结算）
- [ADR-0344](ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md) — FE 从常规轮结束计时，准入和重试按实际绑定补扫（active，部分替代 ADR-0338）
- [ADR-0338](ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md) — FE 按来源反查并回湖核验 MV，角色启动移除本地库（active，部分替代 ADR-0294、0122、0143）。后台发现和重启后的冷索引窗口由 ADR-0344 补充裁决。答复空间规则由 ADR-0374 取代，公开名上限和资格核验保留
- [ADR-0468](ADR-0468-look-up-ldap-groups-under-shared-directory-rules.md) — 登录与取组怎样共用目录连接规则，目录答不出时何时算没有组、何时让请求失败（active，补充 ADR-0334 和 ADR-0357）
- [ADR-0357](ADR-0357-own-directory-logins-and-verification-keys-per-role.md) — 角色如何共享目录登录、选择验签资源及监督密钥轮换与退出（active，补充 ADR-0334，取组和连接规则见 ADR-0468）
- [ADR-0334](ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md) — 角色主监听怎样取得客户端身份、冻结语句用户和组并隔离节点公告与数据源凭据（active，部分替代 ADR-0203、0217、角色配置 0282 和 0310）（保留认证和登记，冒充及查询权限见 ADR-0362）

- [ADR-0298](ADR-0298-bind-trino-session-properties-to-role-and-query-owners.md) — Trino 会话缺省如何归消费角色与 catalog 实例，显式覆盖如何随原语句生效（active）

领域哲学：Server composition root 从固定角色目录确定来源、缺省和跨域有效性，并一次向各 owner 投影类型化输入。
生效配置按角色保管。公开字段沿准确来源授权，部署、监听、进程及存储身份各自有作者，Core 只消费所需能力。

- [ADR-0453](ADR-0453-install-aws-storage-identities-per-role.md) — FE 和 BE 如何独立选择并续期 S3 文件访问身份（active，补充 ADR-0292、ADR-0302）
- [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) — 角色目录如何建立静态定义、独立材料、开发模式及滚动换代（active）
- ADR-0087 — 进程 data runtime 为何由 Server 创建并经 role-local adapter 注入 FE/BE（active）
- [ADR-0282](ADR-0282-role-local-trino-properties-preparation.md) — Trino Properties 为何按角色准备、按启动目录和实际绑定发现，逐字段授权公开来源，并按监听用途控制 HTTP（active）。ADR-0334 部分替代，角色目录和来源校验保留。
- ADR-0107 — TOML startup secret 为何由 Server exact resolve，并向 provider 投影 direct credential（active；Trino Properties 语法见 ADR-0282）
- ADR-0112 — FE/BE 角色启动、management surface 与 ephemeral backend membership 为何保持同一启动路径（active，公告传输由 ADR-0310 部分替代）

#### 历史

- ADR-0059 — 配置为何由组合根注入，而不从进程全局读取（superseded → ADR-0072）
- ADR-0072 — 完整应用配置 wire 为何由 Server 唯一拥有，并投影为各 domain 的 resolved typed input（superseded → ADR-0108）

### error-contracts

领域哲学：用户可见 SQL error 必须由最早拥有完整语义的 domain 产生。Parser 不把已识别的语法能力边界伪装为 catalog
NotFound；Connector 不让通用 field lookup 遮蔽 table-format invariant；Frontend router 不根据文本或错误字符串重猜 SQL
statement family。边界层只能传递或编码 owner 的事实，测试只能验证既定契约，不能成为第二错误 authority。

- [ADR-0219](ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md) — Iceberg lineage 为何只认格式版本、MV为何观察所选快照范围、重复匹配为何按物理行与子句判重并由规划声明Trino错误（active；部分替代ADR-0055的属性准入历史，Provider策略与SQL谓词所有权保留） ADR-0430 保留写入与重复匹配规则，MV 维护按算法检查行谱系。 ADR-0453 替代写入版本和旧文件序列号规则，保留判重。 ADR-0458 将动作码改为子句序号。
- [ADR-0217](ADR-0217-sole-trino-entry-and-application-owned-completion.md) — 客户端为何只保留 Trino，命令形状、领域计数与协议投影为何各有原作者，计数数据页为何仍须终页确认（active；部分替代 ADR-0102/0172/0095/0203，原授权、查询期限、typed 事实与实际退出保留，Scalar 输出由 ADR-0325 退役）（ADR-0335 部分替代，保留命令计数和效果）。ADR-0334 部分替代，唯一 Trino 协议和完成投影保留（[ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 部分替代，规则 6 的语句等待有界，保留完成投影与页重放）
- [ADR-0193](ADR-0193-task-conclusion-proposals-and-settled-points.md) — Task 如何交接提议并由唯一写者裁决（active，部分替代 ADR-0187。单一结论、原始失败与封存前的细化仍有效，原结算屏障和因果交接见 ADR-0378）
- [ADR-0187](ADR-0187-receiver-owned-steps-and-single-task-conclusion.md) — 接收方为何接受后准备、领域失败为何贯穿唯一 Task 结论，并由原 owner 继续观察真实退出（active；仅部分替代 ADR-0095 对已知非 Analyze 执行事实的不透明化，Analyze code/span 与历史 MV 边界保留；规则 5 的隐含同步收据由 ADR-0193 部分替代，单一接受事务、细化及其余规则保留，Driver 调度协作见 [ADR-0313](ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md)）（Root 输入许可由 ADR-0393 撤下）
- ADR-0088 — SQL、Iceberg 与 MV 的错误为何必须在各自 owner 内、跨域 fallback 前收敛（active）
- ADR-0095 — SQL analyze 错误为何以 typed code/span 穿过 Frontend、由 MySQL 边界映射（active；已知非 Analyze 执行事实的不透明化由 ADR-0187 部分替代，MySQL wire 映射由 ADR-0217 部分替代，Analyze 规则保留；MV String 例外由 ADR-0218 部分替代）

### test-fixtures

领域哲学：输入版本与 recipe 由 `versions.json` 唯一声明；普通入口直接消费已有环境，只有实际需要且缺失的输入由同一 builder 创建。消费者使用准备好的端点与只读发布。独占项目、角色退出与普通 schema 清理各有明确归属。

- [ADR-0480](ADR-0480-share-prepared-hive-inputs-with-read-only-sql-suites.md) — 多个读者如何按 HMS 目录绑定同一份 Hive 输入，谁负责首发只读检查和回收（active）
- [ADR-0323](ADR-0323-consume-documented-sql-fixture-inputs.md) — SQL fixture 为何使用文档化的共享和独占项目，以及 READY 怎样绑定和解除登记（active）
- [ADR-0413](ADR-0413-pin-development-runtime-scripts-independently-of-system-images.md) — 如何固定镜像、脚本和源码，按 ID 交接工作盘并按核实提交改名（active，部分替代 ADR-0299 和 ADR-0405）
- [ADR-0405](ADR-0405-retain-development-work-disks-and-publish-verified-builds.md) — 计算换机如何保留原盘、确认写者退出并直接启动指定镜像（active，部分替代 ADR-0299，跨任务复用由 ADR-0413 更新）
- [ADR-0299](ADR-0299-separate-development-images-from-task-work-disks.md) — ECS 开发镜像为何只捕获预装工具的系统盘，任务如何独立选择工作盘容量，以及镜像与模板如何取得 SQL 资格（active，独立工作盘由 ADR-0405 更新，显式验证范围由 ADR-0413 更新）
- [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) — 共享 fixture 如何生成独立角色文件及保留静态真实 listing 证明（active，部分替代 ADR-0283）
- [ADR-0283](ADR-0283-bind-test-catalogs-before-fe-startup.md) — 测试 catalog 为何在 FE 启动前绑定，schema scope 如何决定清理，以及动态 REST 覆盖何时可退役（active；补充 ADR-0191）
- [ADR-0155](ADR-0155-fixture-provisioning-and-offline-verification.md) — fixture 输入为何由 `versions.json` 唯一声明，由显式供给者创建缺失输入（active，调用方由 ADR-0323 部分替代）
- [ADR-0231](ADR-0231-reference-inputs-declared-once-and-bound-per-run.md) — 参照构件为何统一声明、仅在创建时核对、由运行入口按最终选择冻结引用并记录来源（active，连接外部参照时的身份记录由 ADR-0432 部分替代）
- [ADR-0202](ADR-0202-benchmark-ready-after-complete-data.md) — 标准数据为何只在完整后普通发布 READY，删除条件覆盖与原地重建而保留准确只读消费（active，发布规则保留，消费者第 5 条由 ADR-0323 部分替代）
- [ADR-0173](ADR-0173-prepared-dataset-consumption-is-check-only.md) — 已有数据消费者为何仅check准确READY绑定，而实际producer核验与数据写入保留给显式供给（active，只读绑定保留，消费者深检和私有接入由 ADR-0323 部分替代）

#### 历史

- [ADR-0191](ADR-0191-machine-shared-fixture-and-bounded-scratch.md) — 机器 fixture 运行和结算协议（superseded → ADR-0323）
- [ADR-0199](ADR-0199-readonly-observation-and-mutation-settlement.md) — 机器 fixture 运行和结算协议（superseded → ADR-0323）
- ADR-0165 — fixture运行实例按输入版本化及显式绑定/删除的历史模型（superseded → ADR-0191；已有READY消费裁决继续由ADR-0173承载）
- ADR-0141 — fixture 镜像为何只从本机镜像库按 digest 解析、不可变性校验为何移入显式预检（superseded → ADR-0155）
