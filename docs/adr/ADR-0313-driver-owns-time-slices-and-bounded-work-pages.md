---
id: ADR-0313
title: "Driver owns time slices while operators advance through bounded work pages"
domain: [pipeline-execution, memory-governance, provider-spi]
status: active
supersedes: []
partially-supersedes: [ADR-0187, ADR-0159, ADR-0248, ADR-0307]
partially-supersedes-scope:
  ADR-0187: "Shared turn work allowance in the execution facts, rule 3 and the scheduling compromise. Receiver custody, one-output continuation, typed failure, Task conclusion and observed physical exit remain effective."
  ADR-0159: "Host scheduling allowance, split and reader cooperation, and attribution of cooperative pending. Driver-polled streams, scan fanout, runtime-filter gate and observed close remain effective."
  ADR-0248: "Per-turn cooperation allowance in the background table and rule 5. Reader settings, output sizing, complete prefixes and source custody remain effective."
  ADR-0307: "Rules 1, 2 and 5 on the scope exit, per-turn settlement allowance and intake gate timing. Original funding ownership, constraint and activity notifications, withdrawal and actual exit remain effective."
superseded-by: null
partially-superseded-by: [ADR-0318, ADR-0319, ADR-0370]
date: 2026-12-06
provenance:
  - "discussion: 2026-12-01, driver time slices and stable output batch boundaries"
  - "discussion: 2026-12-07 and 2026-12-08, original Work scopes and step-boundary settlement after DPX-5"
code-anchors:
  - "novarocks/execution/kernel/src/exec/pipeline/driver.rs (PipelineDriver::process_in_scope, step_frontier_on_worker)"
  - "novarocks/execution/kernel/src/exec/pipeline/driver_step.rs (WorkPages, StepWork, DriverTurn)"
  - "novarocks/execution/kernel/src/runtime/task/compiled_prepare.rs (prepare_compiled_task_in)"
  - "novarocks/execution/kernel/src/runtime/execution_runtime.rs (DEFAULT_DRIVER_TIME_SLICE)"
  - "novarocks/resource/memory/src/account/work.rs (Account::run_work_scope_with_boundaries)"
  - "novarocks/resource/memory/src/authority.rs (MemoryAuthority::settlement_page)"
  - "novarocks/execution/kernel/src/exec/pipeline/driver_step/funding.rs (DriverFundingTurn)"
  - "novarocks/spi/src/connector/read_stack/page_stream.rs (ConnectorTurn, ConnectorTurnControl)"
  - "novarocks/execution/kernel/src/exec/operators/scan/stream_source.rs (StreamScanSourceOperator)"
---

## 问题

同一个 BE 上的 pipeline 怎样让出执行线程、等待外部事件，并在恢复后保留原输入、资源责任和输出批边界？

## 背景与执行事实

DriverRunner 在 FIFO 就绪队列取得执行线程后开始一轮。同步算子调用在该线程上完成。远端 I/O 由受管 I/O runtime 执行，扫描 Driver 直接 poll 原 page stream。

| 实体 | 所有权与边界 |
| --- | --- |
| Task 准备 | 冻结 R3 行目标及新列逻辑字节软目标，派生工作页政策交给该 Task 的 Driver |
| PipelineDriver | 选择可执行的 EOS、输入接纳、终端推进和上游拉取。保留下一个相位、边、等待代次及原 Root 授予 |
| 接收算子 | 先决定原输入准入。接受后持有准备、计算与输出续体。每次调用至多交付一个输出 |
| 步内工作页 | 每个外层调用建立余额，嵌套阶段共享实际剩余量。行、候选、分支和退休项按访问或尝试核对，清零按实际字宽 |
| Memory | 识别同一线程同一 Work 的嵌套普通进入，提供步界只读句柄和全系统共用的结清页上界 |
| 出资请求和原授予 | 原数据边或算子持有请求及其结果。Driver 在作用域外推进请求的结清页 |
| Connector | 在原解码、跳过空块及 split 切换的自然边界调用不透明的协作点。按原 waker 报告 I/O，按原 close 观察实际退出 |

输出边同时保管尚未交付的原数据及随附授予。下游撤回、失败和物理退出沿 [ADR-0187](ADR-0187-receiver-owned-steps-and-single-task-conclusion.md) 和 [ADR-0159](ADR-0159-driver-polled-connector-scan-streams.md) 的原协议结算。

## 考虑过的选项

1. **以整轮固定工作单位决定公平，设计否决。** 不同算子的单位成本随数据与表达式变化，同一计数也无法判断原数据边的下一步是否具备准入。
2. **让算子通过返回值直接要求回队，设计否决。** 算子能报告自己的续体和原等待。跨边反压、原授予与相邻算子的可执行性由 Driver 汇合。
3. **在安全步界用单调时钟统一判断，采用。** Driver 先完成当前责任，再根据下一动作和时钟选择继续、回队或真实挂起。
4. **让 Driver 每步退出 Work 作用域，设计否决。** 全节点活动代次会随进入和退出改变。普通数据步只读边界事实，作用域由待决出资请求的结清需要决定。
5. **调整 FIFO 就绪排队策略，待评估。** 该层决定已就绪工作取得线程的顺序，需要查询级证据定位它对短查询的影响。

## 裁决

1. **Driver 独占时间片。** 取得线程时开始计时。优先核对原错误、取消、控制、前缀退休和已开始的退出。有可执行工作时，即使时间片为零，本轮也完成一个实际调用。步结果先安置到原边或算子，再从已保存的后继位置核对下一动作。下一动作可执行且时间片到期时回到就绪队列。
2. **续体与真实等待各走原责任。** 原 RawInput 遇 `Deferred(Wait)` 仍留在边。登记原 observable、observed generation 和 deadline 后复查。`ResumeExisting` 先推进原接收器已有工作。Root workspace 等待保持原授予和实际 backing。全图暂时无立即动作时使用实际数据或退出观察。既无可执行义务也无真实等待的未完成状态沿原失败通道报告。
3. **每步共享 R3 工作页。** 从 Task 冻结的行目标及字节软目标换算算法访问单位，定宽访问至少有一个元素。嵌套助手借用同一余额，无输出路径仍按访问计数。稀疏路径按实际前缀向原 Work 取资，扩容先计入新旧存储同时占用的峰值，旧存储实际释放后归还该段额度。工作页限制调用内访问，输出批由原策略决定。
4. **时间片保持输出边界。** 固定输入、R3、Work 和确定的下游事件时，恢复后交付相同顺序、内容、每批行数和最终 EOF。未满前缀、待交付输出、raw 和 Root 授予留在实际 owner。EOS 后按原事件观察真正退出。
5. **扫描沿不透明的宿主协作点。** Driver 持有轮次终点和只读协作观察。Worker 与 Provider 共享同一 `ConnectorTurn`，切换 split 复用原轮次。一个到期的协作点自唤醒一次并挂起一次，重入恢复原操作。扫描 Driver 据此区分协作与外部等待，每步最多取一个输入块，被过滤为空的块也完成该步。Reader 规模和完整输出前缀延续 [ADR-0248](ADR-0248-parquet-reader-sizing-and-scan-output-policy.md) 的原策略。
6. **运行时采用一个默认时间片。** `ExecutionRuntimeConfig` 携带 `DEFAULT_DRIVER_TIME_SLICE`，DriverRunner 从该配置消费。正式取值以同一构建、数据、拓扑、线程数和 FIFO 条件下的原生 1 FE + 3 BE 测量为依据。分别观察短查询端到端 p95、自身就绪等待和完整的 SSB Q4.1→Q4.2→Q4.3 组吞吐。实际 enqueue 区分首次调度、事件恢复和时间片回队，以原查询、attempt、Task 与 DriverRunner 关联。结合探测 CPU、实际探测行和单步长尾定位变化。

7. **Work 作用域按实际结清需要进出。** 普通路径一轮只进入一次原 Work。同一线程对同一 Work 的嵌套普通进入沿用线程绑定，累积净增长，不改变活动计数或代次。跨 Work 和清理作用域各自完整进出。每步安置结果后以原 Work 句柄只读检查关闭状态、段净增长和就地结清页数。每个作用域段末沿原发布检查取得原类型失败。
8. **短缺在步界离开原作用域。** 首页随发起数据步在作用域外推进。仍有扫描时，续页占原请求算子的遍历位置，受时间片约束。只等活动、余额或约束时沿原通知停放。Memory 用一次完整维护遍历、原请求准入、Work 来源与验鲜的现有计数界定结清一页。legacy caller 在原数据步内就地结清并消费同一页定义。监督维护保持原周期与预算。
9. **闸门按步检查并继续排空。** 步界出现普通净增长且有效闸门拦新摄取时，本轮立即刷新源头排空处置。已开始的读取、原范围、合批前缀、交付和已确认 EOF 保留原责任。DPX-3 继续使用段净增长和排空时交付已累积前缀的约定。Exchange 补授信在并发释放空间后从下一步续接原范围，sink 结束时一步最多推进每条流一个发送窗，已有数据刷完后发送 End。
10. **运行证据区分实际动作。** Driver 的一步时长区分普通数据、包含就地结清的数据步和作用域外结清页。实际入队按首次调度、通知、期限复查和时间片让出计数。Memory 按步界和 legacy 两条路径记录页、耗时、访问和页内活动代次变化。

## 接受的妥协（诚实记录）

- 时间片是协作目标。一个同步调用可以在到期之后完成，取消在原检查点生效。排在前面的轮次及最慢的单步共同影响 FIFO 下的尾部等待。
- 原输入、未满批、原授予和遍历游标可能跨多轮保留。真实退出仍由原 owner 报告，调度结束与工作资源结算各自取证。
- legacy 就地结清占用当前同步步，由实际访问页与耗时指标显露。MEM-1 继续负责 legacy 统一与节点级请求静止。
- 常设指标使用低基数出口标签和分算子 profile 最大值。查询级身份使用有界的单次采样，记录实际开销与采样窗口。

## 何时重新评估

- 单步时长频繁超过时间片目标时，用 `OperatorMaxStepTime`、单步时长分布和实际访问量定位可拆分的内核或工作页。
- 同等输入与计划下，若短查询的就绪等待主导延迟，评估 FIFO 就绪队列的公平策略。队列策略、实际 worker 数、负载形状或默认 R3 改变时，重测时间片。
- Provider 新增长时间同步解码或 merge 时，核对可恢复游标、自然协作点及原操作的实际退出。
