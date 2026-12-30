---
id: ADR-0469
title: "Build key indexes from routed pages and deliver keys by explicit row position"
domain: [join-execution, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0205
    scope: "Ruling 4 on merging route partials and bounding an active W×L frontier; exact completion, phase barriers and caller ownership remain active"
    link: "ADR-0205-shared-local-key-index-and-consumer-row-topology.md"
  - id: ADR-0212
    scope: "Ruling 3 on retained route cursors that must still claim merges; generation-based waiting and range delivery of assignments remain active"
    link: "ADR-0212-shared-join-stages-and-exact-demand-retirement.md"
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 batched local key index builds"
code-anchors:
  - "novarocks/execution/kernel/src/exec/hash_table/key_index/bulk_build.rs (BulkBuildGraph, PagePosition)"
  - "novarocks/execution/kernel/src/exec/hash_table/key_index/route.rs (PageRoute, RouteDirectory)"
  - "novarocks/execution/kernel/src/exec/hash_table/key_index/hash_build.rs (PartitionBuildCursor)"
  - "novarocks/execution/kernel/src/exec/hash_table/key_index/assignments.rs (BulkAssignments, PagePairs)"
  - "novarocks/execution/kernel/src/exec/shared_stage/key_build_worker.rs (KeyBuildWorker)"
---

## 问题

多个 Driver 共同为一批已采集的键建索引时，怎样把行分给哈希分区，又怎样把每一行的键编号交还给调用方？

## 背景与执行事实

键列和哈希在采集时已经按页保存。建表只需要知道每个分区拥有哪些行，不需要再复制键。

| 实体 | 内容 | 谁写，何时可读 |
|---|---|---|
| `PageRoute` | 一个页段的行号，按分区分组并保持输入次序 | 一个任务写完整段，全部页段完成后共同发布 |
| `RouteDirectory` | 全部页段，按领取序号排列 | 归类阶段结束时一次建成，各分区共享只读引用 |
| `PartitionBuildCursor` | 一个分区的私有表、当前位置和待恢复的增长 | 只归领取它的 Driver |
| `PagePairs` | 一个页段的行号和键编号 | 索引就绪后交给调用方 |

行号在页段内按分区分组，因此配对的次序不是行的次序。第几个配对不能当作第几行使用。

工作额度按行计算。一次调度的行数上限与采集页的行数上限来自同一项输出策略，通常一页恰好用完一次额度。

## 考虑过的选项

**边归类边合并。** 归类者按分区攒小片段，攒满就交给合并者，用槽位和队列限制未合并的数量。它能较早释放片段，但每个片段都要排队、加锁和唤醒，归类者还会因队列已满而停下。输入在建表前已经完整采集，限制片段数量省不下多少内存。按设计否决。

**先归类，全部完成后各分区独立建表。** 归类者只写自己的页段，建表者只写自己的表，两个阶段之间有一次全体等待。Velox 的并行 Join 建表也先按分区归类，再由各线程写互不重叠的范围。选定。

**多个 Driver 写同一张并发哈希表。** 不需要归类，但插入、扩容和字典列代表值都要协调。按成本否决。

**把键编号还原成输入次序后再交付。** 调用方可以按下标取行，代价是每行多一次随机写和一份数组。现有调用方都不依赖行的次序。按成本否决。

## 裁决

1. **整页领取。** 任务按批次、页、起点的次序领取整页。本次额度不够一整页时留给下一次调度。只有超过完整额度的页才切段。领取时已扣除额度，领到的页在同一次推进内读完。空页和空批次各计一次，跳过它们时照常检查取消。
2. **归类和建表是两个阶段。** 全部页段归类完成后，各分区才开始建表。一个分区的计数、预留、插入和封存属于同一个任务，中间没有第二次全体等待。
3. **按全输入估计预留。** 每个分区的初始容量取全输入不同键数的平均份额再加四分之一，不超过该分区的准确行数。估低时照常增长，不为分区单独估计不同键数。
4. **一个 Driver 至多持有一个任务。** 做完才领下一个。没有可领的任务时等待代次变化，等待内存时保留原任务和原申请。
5. **行号显式交付。** 调用方从 `PagePairs` 取每个配对自己的页内位置和键编号，不用配对的序号推算行。同一页段的配对次序固定，可以从任意配对续读，也可以重读。不参与的行没有配对。
6. **没有参与行就直接就绪。** 这时索引为空，也没有页段。
7. **映射不保管输入页。** 行号和编号自有存储，建表图和采集页可以先释放。

直接整数布局沿用原来的标记、计数、填值阶段，领取与交付遵守同样的规则。键相等、NULL 政策、阶段屏障、失败锁存和 `Ready` 的唯一发布仍按 ADR-0205。物理行、CSR 和匹配状态仍归各调用方。

## 接受的妥协（诚实记录）

- 归类期间没有分区可以建表。最后一页较慢时，其他 Driver 空等。
- 每个页段保存 P + 1 个偏移，P 是分区数。页很小而分区很多时，偏移可能比行号还占空间。
- 分区之间不拆分。大部分行属于同一个键时，建表阶段仍由一个 Driver 完成大部分工作。
- 调用方必须按显式行号取值，误用序号时类型系统不会提醒。

## 何时重新评估

- 测量显示归类阶段的等待或偏移数组成为主要成本时，评估合并小页或减少分区。
- 单个热点分区持续决定建表时间时，评估分区内并行或并发哈希表。
- 出现依赖输入次序的调用方时，评估由该调用方自行还原次序。
