---
id: ADR-0422
title: "Admit statements through hierarchical resource groups"
domain: [distributed-query-lifecycle, configuration]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0439
    scope: "Enable group memory limits and per-group exports. Retain selection, policy and grant lifetime."
    link: "ADR-0439-apply-current-worker-memory-at-statement-admission.md"
  - id: ADR-0427
    scope: "Enable CPU and physical scan quotas and qualify grants by effective capacity. Retain selection, queue policy and permit lifetime."
    link: "ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md"
partially-supersedes:
  - id: ADR-0335
    scope: "Limit the single global FIFO rule to default mode. Retain one grant and settlement per statement."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
  - id: ADR-0395
    scope: "Enable executable file configurations. Preserve parsing, validation and diagnostic origins."
    link: "ADR-0395-interpret-resource-group-files-as-trino-does.md"
  - id: ADR-0418
    scope: "Enable the file manager. Preserve selection and template bindings."
    link: "ADR-0418-keep-resource-group-paths-and-template-bindings-together.md"
related: [ADR-0362, ADR-0410, ADR-0414, ADR-0416]
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27, hierarchical statement admission and file resource groups"
code-anchors:
  - "novarocks-server/library/src/deployment_config/resource_groups.rs (prepare, FileManager)"
  - "novarocks/query/admission/src/configuration.rs (ConfigurationManager, SelectedGroup)"
  - "novarocks/query/admission/src/admission.rs (StatementPlace::submit, QueryAdmission::advance, StatementAdmission::snapshot)"
  - "novarocks/query/admission/src/admission/tree.rs (Queue::resolve, Queue::refresh, Queue::select_waiter)"
  - "novarocks/query/admission/src/admission/policy.rs (Candidates::choose)"
  - "novarocks/query/statements/src/query_control/client_lifecycle.rs (ObservationTimes::observation, settle_client_query)"
---

## 问题

一条语句如何只申请一次名额，同时遵守叶组和所有祖先的并发、排队与调度规则？

## 背景与执行事实

假设父组允许两条语句并发，交互、批处理各限一条。两组都已占满，交互请求先排队，批处理请求后排队。
批处理归还一位时，交互组仍满，后到的批处理应能启动。父组需要知道哪些直接子组能继续。

| 责任 | 所有者与依据 |
|---|---|
| 加载与选组 | Server 准备不可变文件，文件管理器按原请求匹配。未部署文件时，准入器绑定默认 `global` |
| 运行与等待 | 每个 coordinator 的 `QueryAdmission` 按实际分段维护多棵树。各根独立决定名额，共用调度锁 |
| 首因与交付 | 原语句的 `StatementPlace` 保管决定和许可位置。结果窗口、终页交付与实际作业各自收尾 |

## 考虑过的选项

- **按层选取，整条路径一次授予，采用。** 沿用 Trino 484 的配置管理器、实际组实例和逐层候选。一个等待者只登记在一个叶组，祖先汇总计数。
- **单个全局 FIFO，设计否决。** 队首会挡住仍有余量的兄弟组。即使跳过受阻者，语句到达顺序也不能表达各级子组恢复资格的先后。
- **逐级领取许可，设计否决。** 复用单队列容易，但占着父组名额等待子组会阻止其他分支启动，取消还要处理部分授予。
- **每次抽签重建整队票表，成本否决。** 实现更短，但连续移除一批失效者时会在共享锁内反复扫描，累计工作量可达平方级。

## 裁决

### 选组一次，接收时才发布

保留 [ADR-0395](ADR-0395-interpret-resource-group-files-as-trino-does.md) 的文件解释与诊断和
[ADR-0418](ADR-0418-keep-resource-group-paths-and-template-bindings-together.md) 的模板绑定。
预览与启动均允许可执行的文件。Server 对全部模板检查有效值，拒绝尚不执行的 CPU 和扫描限额、
固定字节或非 100% 的内存软线及启用的统计导出。文件模式校验默认组的两个限额，但不叠加它们。

遵循 [ADR-0410](ADR-0410-select-statement-groups-before-applying-session-overrides.md) 的先后次序。
首次 GET 认领且准备成功后，在调度锁外按原身份、完整正文和准备后的类别等条件选择一次。
无匹配或展开失败即结束。直接提交和延后提交都在适用的顶层属性、授权和期限准备完成后交出原选择。
准入器先核对原位置、开放状态、取消和期限，接收后在建组前发布路径。未接收的请求不能改变运行树。

### 按实际路径复用首次成功配置

1. 从根按段查找一次。`["g","a.b"]` 与 `["g","a","b"]` 分开计数。遇到缺段才沿同一选择派生父级，
   共享分段并缩短可见前缀，再从父到子配置缺失部分。持锁期间只读本地绑定。
2. 父组仍有本地等待者时，在挂接前拒绝创建子组。仅有运行者时可以挂接，原运行者仍按原位置归还。
   首次挂接立即让父组在本进程内永久失去直接接收语句的资格。
3. 挂接后按实际父组配置。父组为 `query_priority` 时子组继承该策略，显式冲突则失败。
   其他情况下省略策略取 `fair`。失败保留挂接对父组的影响，子组未登记，下次可以按另一模板重试。
4. 同一实际路径首次成功后，后续选择共享设置与计数，即使首条语句随即被拒。
   例如 `g.alice` 和 `g.${USER}` 都指向用户 alice 的同一组。运行树只保存实际分段与调度状态，释放本次选择上下文。

### 只在叶组等待，按层维护候选

每级的 R 为本组和后代已授予未归还数，Q 为实际在队数。全路径 R 都低于各自硬并发就直接启动，
即使队满也可授予。否则逐级检查 Q，任一级没有等待位即拒绝并记下受限层级。仅在需要且允许入队时要求
`query_priority` 为正。实际入队沿路径增加 Q，转授予在同一次更新中扣 Q、增 R。

每级分别索引本地等待者和合格直接子组。子组自身有运行余量且有可选等待者才合格，父组满载仍保留这些候选。
从根逐层选取，授予、出队与归还后只沿受影响路径向上刷新。下表 n 指本级相应集合的候选数，w 为子组权重。

| 策略 | 直接子组 | 本地语句 | 索引与代价 |
|---|---|---|---|
| `fair` | 最早取得资格者先，选后轮转 | FIFO | 按进入序号的有序表，增删 O(log n) |
| `weighted` | R 低于自身软并发时取 2147483647 × w 票，否则取 w 票 | 按优先级票数抽取 | AVL 树用 u128 累计子树票数，增删、改权、按票定位均为 O(log n) |
| `weighted_fair` | 在合格者中取 `(R / (1 + ΣR)) / (w / Σw)` 最小者 | 高优先级先 | 仅选子组遍历本级合格集合 O(n)，本地沿用优先级索引 |
| `query_priority` | 比较直接子组本地最高优先级，只有后代在等时记 0 | 高优先级先 | 按优先级降序、进入序号升序的有序表，增删 O(log n) |

票数乘数沿用 Trino 484 的 `Integer.MAX_VALUE`，只改变概率。份额比沿用其双精度除法顺序，
先算两份比例再相除。比较份额或优先级时，同分按候选进入顺序处理。

**选中即轮转。** 调度锁内逐条取得原请求锁，用各自的单调时刻复核首因、期限与关闭。
取消先胜即禁止授予，实际出队才扣 Q。即使选到失效者，沿途已取走且仍合格的子组也重新排尾，再从根选择。
按位置直接撤回时，连续合格的子组保序。关闭时移除所有等待者，包括暂不合格的分支。唤醒与回调在锁外交付。

### 按原申请归还和观察

[ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md) 的全局 FIFO 只适用于默认模式。
两种模式都按原语句授予一次，运行项按申请身份记录目标组，子计算沿用原许可。授予即占 R，包括尚未领取和等待 Worker 的语句。
撤回未领取的授予时，移除原运行项并归还相应的窗口计数。关闭不撤销既有授予。领取后在必要计算和业务完成且结果取尽时归还，
失败则在结论已定且停止新增交付后归还。按 [ADR-0414](ADR-0414-own-statement-admission-delivery-and-execution-separately.md)
独立观察终页、统计与实际退出。

一次查询详情或一行系统表共用一个准入快照。路径仅在获准查看原查询时展示。等待从实际入队计到出队，
与决定时刻分开。历史保留只读观察，下一次读取能看到稍后的归还。文件组名可能含 SQL 捕获，
因此文件模式错误只说明原因，按原查询 ID 关联路径。默认组保留原 `global` 提示。

全局运行与等待各按原申请计一次，峰值取同时在队总数的最大值。保留登记、认领时的排空拒绝计数。
已认领语句只在首次结算时按胜出的准入拒绝计一次，包含关闭、父组本地排队阻止建子、策略冲突、
非叶直投、队满和入队优先级非正。未匹配、展开、属性、授权失败以及取消、到期和重放不增加该数。

## 接受的妥协（诚实记录）

各根共用锁，连续复核和大批合格兄弟组的份额比较会拖长其他根的等待。取消到实际出队之间，
新申请仍可能看到队满。保留空组到进程退出能维持首次配置及挂接语义，动态分段越多，常驻实例越多。
和 Trino 484 不同，当前省略或显式 100% 的组内存软线都不执行。文件模式下的准入错误不插入动态组名，排查需查看授权详情。

## 何时重新评估

- 若实测共享锁等待成为瓶颈，按根数、合格子组数和失效队列长度复核锁粒度与索引代价。只有候选规模和重建开销有实测依据时再考虑整队抽签。
- 若动态名称导致常驻内存压力或要求热加载，先定义空组回收、已有挂接与首次配置的延续规则。
- 接入 CPU 和扫描配额时，从原申请向运行项移交[原语句累计用量](ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)来源，锁外采集，刷新与归还时补差。接入内存反馈时先更新占用，归还时先扣该项贡献。两者均先刷新资格再从根推进，无需新请求触发。组统计与导出复用同一事实，区分提交至决定和实际排队两段时间。
