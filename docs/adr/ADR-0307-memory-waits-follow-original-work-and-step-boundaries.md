---
id: ADR-0307
title: "Memory waits follow original Work and step boundaries"
domain: [memory-governance, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0313, ADR-0315]
partially-superseded-by-scope:
  ADR-0313: "Rules 1, 2 and 5 on the scope exit, settlement allowance and intake gate timing."
partially-supersedes: [ADR-0239]
related: [ADR-0282, ADR-0289, ADR-0166]
date: 2026-12-02
implementation-status: implemented
verification-status: pending-candidate-validation
provenance:
  - "discussion: 2026-12-02 accepted step-boundary memory waits and ordinary scalar allocation"
code-anchors:
  - "novarocks/resource/memory/src/maintenance.rs (RecordVisitBudget, DomainRequestProgress)"
  - "novarocks/resource/memory/src/account/work.rs (Account::run_work_scope_with_growth)"
  - "novarocks/execution/kernel/src/runtime/node_memory.rs (NodeMemory, MemoryWait)"
  - "novarocks/execution/kernel/src/runtime/node_memory/request.rs (FundingRequest)"
  - "novarocks/execution/kernel/src/exec/pipeline/driver.rs (PipelineDriver::process)"
  - "novarocks/execution/kernel/src/exec/pipeline/shape/source.rs (SourceKernel::source_drain)"
  - "novarocks/execution/kernel/src/runtime/scalar_memory.rs (RuntimeScalarMemoryScope)"
---

## 问题

BE 执行如何在内存暂时不足时交还线程，同时保留原请求和能释放内存的执行进度？

## 背景与执行事实

一次成功分配及其最终释放由进程分配器记在原来源。Memory 在已治理 Work 的安全点裁决查询自身上限，并在新增资金承诺抵达根时核对节点可授予余额。后者同时看有效目标、根承诺和完整覆盖中的树外普通内存与独立 backing。有效目标、普通观测和已授权的资金承诺具有各自的版本与作者。

| 对象 | 原作者 | 责任 |
|---|---|---|
| 普通步与安全点 | 执行 Work | 标量调用、SQL/JSON 中间结构与 BE 准备期元数据以普通内存归属。发布检查和查询自身上限沿原 Work 裁决 |
| 受治理增长决策 | Memory | 按同一个记录访问额度推进准入、结清和验鲜。完整短缺指出原申请、限制账户、政策修订及账本修订 |
| 一次原申请 | 容器或 Participation | 未接受输入留在原边，已接受输入沿续算位置推进。结果只交回原槽，用前撤回沿原资金作者退回 |
| 内存等待与闸门 | BE Execution | 对节点可用性和真实限制账户分别安装可撤销观察。排空时由原源头报告已有工作和无需摄取即可确认的 EOF |

## 考虑过的选项

- **设计否决。** 给每个 driver 预留工作集，再在标量或准备期同步等补额。这能预留一次调用的全部需求，但短缺时会占用执行线程和 Work 名额，且可能同时挡住能释放容量的下游。
- **设计否决。** 节点超目标时阻塞所有数据步骤。这会停止已经持有数据的算子、结束传播和下游释放。闸门需要明确的源头摄取边界。
- **设计否决。** 仅订阅节点余额。可授予给某个资源组的资金可能随该组政策单独恢复，节点余额和其他组的资格可以保持原值。
- **待评估。** 有完整压力证据时，先由原宿主、随后由跨节点协调主动收集排空结果并定向交回。启用集群强制依赖可复核的限制或压力证据及真实受害者退出。

## 裁决

1. **普通量沿原 Work。** 标量、SQL/JSON 和准备期按普通内存归属。原来源校验、构造错误、kernel 错误、停止和首次发布保持现有作者。共享扫描计时器的队列和定时堆由 BE 计时服务归属，即使提交期限的调用位于查询 Work 内。轮末先按原 Work 裁决自身限额，退出作用域后再用普通净增长检查节点闸门。此规则部分替代 ADR-0239 对 Execution 标量宿主逐次出资和结算的选择。
2. **短缺在作用域外完成。** 准入只取得当前可确定的结果，未定的原申请退出线程作用域。每轮对实际账户、资金域和 Work 记录共享一个访问额度。有扫描可继续时公平再排，只等原活动结束时安装观察并复查。确定拒绝沿原类型失败。
3. **通知按实际约束发布。** 只有覆盖下的实际正余额改善、目标上调或有效闸门解除推进节点可用性。限制账户的资格变化通知等待它的申请。安装观察后用原拒绝修订和申请前节点代次复查，换约束时替换观察。
4. **原授权只交回一次。** 新域的首次用权在等待调度时受保管。取消、需求撤回、重新进入 Work 失败或槽被销毁时，仅退还未消费权利。公共等待槽保管同一原操作与结果，已有域的真实净增裁决和撤回由该域的资金作者负责。
5. **闸门内执行旧责任。** 有效闸门且本轮普通净增长为正才拦截新摄取。保持控制、原边输出、已开始读取和已领取范围的续算。源头可证明空队列 EOF 时沿原路径结束。前沿包含推进旧工作的条件及其最早重查期限，Memory 条件本身沿语句停止路径退出。
6. **证据按原约束复核。** 登记区分结清、原申请的完整短缺、纯闸门排空三种事实。后续主动结清核实仍受限的具体申请，或仍超目标且相关排空再无进展的节点状态。集群仲裁先查候选是否能释放该约束内的责任，再应用受害者排序。当前生产强制保持关闭，完整共享不足沿原失败返回。

## 接受的妥协（诚实记录）

- 普通内存可能在同步步内部瞬时超出节点目标，峰值会随输入和算法增长。轮末只能约束新摄取并检查查询当时仍持有的普通量。
- 活跃 Work 或直接记账事件会推迟完整覆盖。原宿主可以立即交回有足够证据的允许或终结结果，持续短缺需要继续取证。
- 当前交付记录本地等待和真实条件。跨节点主动回收、真实同域净增和受害者退出按各自生产链路验证。

## 何时重新评估

- 能采集物理压力、准确观察相关释放并完成主动排空时，验证节点压力与账本目标的一致性。
- 两类仲裁证据可由 FE 复核、选定工作确实释放原约束且能观测实际退出时，评估开启生产强制。
- 引入新的摄取源或容器时，检查其原工作续算、无摄取 EOF 与新申请能否经各自的原拥有者表达。
