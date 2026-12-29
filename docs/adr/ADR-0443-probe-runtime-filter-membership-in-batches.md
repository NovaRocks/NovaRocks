---
id: ADR-0443
title: "Probe runtime filter membership in batches against a shared local index"
domain: [runtime-filter]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0043
    scope: "Replace scalar membership probes with borrowed batches. Execution still owns row and scan decisions."
    link: "ADR-0043-runtime-filter-artifact-query-and-evaluator-boundary.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 batch membership and consumer-local integer indexes"
code-anchors:
  - "novarocks/execution/kernel/src/runtime_filter/evaluator/membership.rs (MembershipBatchQuery, Batch)"
  - "novarocks/execution/worker/src/runtime_filter/artifact_query/integer.rs (IntegerIndex, Index)"
---

## 问题

扫描和 Join 反复查询同一份精确集合时，怎样让多个 Driver 共用索引，同时让执行内核统一决定每一行的去留？

## 背景与执行事实

| 对象 | 掌握的事实 | 负责的决定 |
|---|---|---|
| Worker 的 `WorkerMembershipQuery` | 已校验、按值排序的产物，冻结的键声明和 NULL 语义 | 值是否属于集合，闭区间能否相交 |
| Kernel 的 `RuntimeFilterSnapshot` | 绑定、版本、摘要及对应的成员查询或有序查询 | 让消费者借用已发布的同一版本 |
| Kernel 的 `Batch` | Arrow 载体、逻辑行序、有效位和受控执行上下文 | 生成行掩码和计数，按求值结果处理错误与效果 |

有序编码可用来判断闭区间。逐行查集合时，每个键都会重复支付动态调用、定位和比较编码值的成本。行探测可在版本存活期间复用同一个查询结构。该结构的生命期与跨进程传输的字节有别。

## 考虑过的选项

- **采用批量借用与消费端索引。** 参考 Velox 按跨度与键数选择位图或哈希表的做法。位图允许覆盖小跨度，稀疏键保留完整值。保留有序编码供范围查询。
- **设计否决**。让 Worker 接收 Arrow 批次并返回最终筛选结果会分散有效位处理、错误分类和行效果的决定权，违反 [ADR-0043](ADR-0043-runtime-filter-artifact-query-and-evaluator-boundary.md) 中仍有效的执行边界。
- **成本否决**。给整数再加一条小集合二分路径能省去部分建表成本，但要维护第三种查询算法及切换规则。逐键单值接口还会把分派成本带回每一行。
- **待评估**。按线路体积更换产物表示可提高大集合的可用性，需要另外衡量传输、物化和预算的影响。

## 裁决

1. **按绑定提供查询。** 成员查询统一使用 `MembershipBatchQuery::probe`。输入为原生切片或分块转换的借用视图，输出为从低位开始写入的命中字。类型声明保留时间单位、时区和小数标度。有序查询保留单值接口。Connector 范围判断继续读同一产物。
2. **按快照建索引。** 本地和远端在组装成员查询时从已校验的定宽值建立索引。纯发送无需建索引。整数、日期与无时区时间戳共享对应位宽的实现。对非空集合，首尾跨度含两端并在宽整数上计算。若所需 64 位字数不超过 `max(32, 4 × 键数)` 且可寻址，选位图，否则用精确哈希集合。32 字对应约 2,048 个连续位置，4 字对应每键 256 个位置。这是参考 Velox 的速度与空间折中，等号归位图。空集与仅 NULL 集合都无需整数索引。
3. **执行内核决定行语义。** 定宽原值可探测任意 NULL 槽，文本与关系时间键只转换有效值。Kernel 合并有效位和版本固定的 NULL 结论，清除尾部填充位并按字计数。按原受控工作窗口观察中断，长文本比较继续分段检查。允许放行的拒绝保留整批输入，契约错误及中断沿原路径失败。只有完成的结果才能产生效果。
4. **沿用发布检查。** 查询对象随 NodeExecution 的内存上下文分配和检查，未采用的候选随引用释放。索引不写入传输产物，不改变产物预算或发布判据。

## 接受的妥协（诚实记录）

有序集合和索引同时驻留。位图可能比紧凑哈希表大，并发重复交付可能短时重复构建。探测行少时准备成本可能无法摊薄。非整数集合仍按原有序值查找。批量接口本身不保证端到端提速。

## 何时重新评估

- 若稀疏小集合或低复用版本的准备与查询总成本主导工作量，再对照本机值二分与现有两种表示。
- 若目标机器的缓存压力或发布前内存超限显著增加，在相同集合与输入上比较位图和哈希的时间与驻留量，复核密度规则。
- 若可用性受传输产物预算限制，单独对照线路表示及预算，分别记录实际发布、过滤行数和下游工作量。
